use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::signal::token::Rgb;
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::wave_field as wave;

const L: usize = 65536;
const K: usize = 1530;
const RESIDUES: usize = 16;
const ORBIT: usize = 4096;
const WORDS: usize = ORBIT / 64;

type Boundaries = [[u64; WORDS]; RESIDUES];

fn color_rank(rgb: Rgb, brightness: u8) -> Option<usize> {
    let Rgb { r, g, b } = rgb;
    let v = brightness;

    if v == 0 || r.max(g).max(b) != v {
        return None;
    }

    let w = usize::from(v);

    if r == v && b == 0 && g < v {
        Some(usize::from(g))
    } else if g == v && b == 0 && r > 0 {
        Some(w + usize::from(v - r))
    } else if g == v && r == 0 && b < v {
        Some(2 * w + usize::from(b))
    } else if b == v && r == 0 && g > 0 {
        Some(3 * w + usize::from(v - g))
    } else if b == v && g == 0 && r < v {
        Some(4 * w + usize::from(r))
    } else if r == v && g == 0 && b > 0 {
        Some(5 * w + usize::from(v - b))
    } else {
        None
    }
}

fn lattice_offset(tick: u64) -> usize {
    (L / 4 + 80 * (tick % 4096) as usize) % L
}

fn lattice_rank(x: usize, phase: Turn32, tick: u64) -> usize {
    assert!(phase == Turn32::ZERO || phase == Turn32::HALF);

    let phase_offset = (phase.0 >> 16) as usize;

    let offset = (lattice_offset(tick) + phase_offset) % L;

    let common = (x + L - offset) % L;

    let seed = (common as u32) << 16;

    let rgb = wave::color_at(phase, 128, 128, tick, seed).unwrap();

    color_rank(rgb, 255).unwrap()
}

fn parity_counts(phase: Turn32, tick: u64) -> Vec<[u64; 2]> {
    let mut counts = vec![[0u64; 2]; K];

    for x in 0..L {
        let rank = lattice_rank(x, phase, tick);

        assert_eq!(rank, K * x / L);

        counts[rank][x % 2] += 1;
    }

    counts
}

fn shifted_boundaries() -> Boundaries {
    let mut result = [[0u64; WORDS]; RESIDUES];

    let ranks: Vec<usize> = (0..L).map(|x| lattice_rank(x, Turn32::ZERO, 0)).collect();

    for residue in 0..RESIDUES {
        for i in 0..ORBIT {
            let x = residue + RESIDUES * i;

            let previous = (x + L - RESIDUES) % L;

            if ranks[x] != ranks[previous] {
                result[residue][i / 64] |= 1u64 << (i % 64);
            }
        }

        let count: u32 = result[residue].iter().map(|word| word.count_ones()).sum();

        assert_eq!(count as usize, K);
    }

    result
}

fn boundary_union_count(a: &[u64; WORDS], c: &[u64; WORDS], displacement: usize) -> usize {
    let word_offset = displacement / 64;
    let bit_offset = displacement % 64;

    let mut count = 0usize;

    for i in 0..WORDS {
        let j = (i + word_offset) % WORDS;

        let shifted = if bit_offset == 0 {
            c[j]
        } else {
            (c[j] >> bit_offset) | (c[(j + 1) % WORDS] << (64 - bit_offset))
        };

        count += (a[i] | shifted).count_ones() as usize;
    }

    count
}

fn seed_coordinates(seed: u32, tick: u64) -> (usize, usize) {
    let u = (seed >> 16) as usize;
    let v = (seed & 0xffff) as usize;

    let offset = lattice_offset(tick);

    let x = (offset + u + v) % L;

    let y = (offset + u + L - v + L / 2) % L;

    (x, y)
}

fn predicted_shifted_diversity(boundaries: &Boundaries, seed: u32, tick: u64) -> usize {
    let (x, y) = seed_coordinates(seed, tick);

    assert_eq!(x % 2, y % 2);

    let r = x % RESIDUES;
    let s = y % RESIDUES;

    let displacement = (y / RESIDUES + ORBIT - x / RESIDUES) % ORBIT;

    boundary_union_count(&boundaries[r], &boundaries[s], displacement)
}

#[test]
fn vision_m7d_exact_surface_alphabet() {
    let mut full_surface = BTreeSet::new();
    let mut brightness_levels = BTreeSet::new();

    let mut checked = 0u64;

    let phase = Turn32(0x12345678);
    let tick = 257u64;

    for j in 0..=128u32 {
        let brightness = (128 + 127 * j / 128) as u8;

        brightness_levels.insert(brightness);

        let alphabet_size = 6 * usize::from(brightness);

        let mut seen = vec![false; alphabet_size];

        for common in 0..L {
            let seed = ((common as u32) << 16) | 0x9abc;

            let rgb = wave::color_at(phase, j, 128, tick, seed).unwrap();

            let rank = color_rank(rgb, brightness).unwrap();

            assert!(rank < alphabet_size);

            seen[rank] = true;

            checked += 1;
        }

        assert!(seen.iter().all(|&hit| hit), "missing color at j={j}");

        for rank in 0..alphabet_size {
            full_surface.insert((brightness, rank));
        }
    }

    assert_eq!(brightness_levels.len(), 128);
    assert_eq!(full_surface.len(), 147_072);
    assert_eq!(checked, 8_454_144);

    println!("M7D_SURFACE_CHECKS={checked}");

    println!("M7D_BRIGHTNESS_LEVELS={}", brightness_levels.len());

    println!("M7D_SURFACE_COLORS={}", full_surface.len());
}

#[test]
fn vision_m7d_exact_pointwise_seed_multiplicity() {
    let expected = BTreeMap::from([
        (1764u64, 64_516u64),
        (1806, 648_208),
        (1848, 814_088),
        (1850, 814_088),
    ]);

    for tick in [255u64, 256, u64::MAX] {
        let a = parity_counts(Turn32::ZERO, tick);

        let c = parity_counts(Turn32::HALF, tick);

        assert_eq!(a, c);

        let width_42 = a.iter().filter(|v| v[0] + v[1] == 42).count();

        let width_43 = a.iter().filter(|v| v[0] + v[1] == 43).count();

        assert_eq!(width_42, 254);
        assert_eq!(width_43, 1276);

        assert!(a.iter().all(|v| v[0] > 0 && v[1] > 0));

        let mut histogram = BTreeMap::new();
        let mut total_seeds = 0u64;

        for left in &a {
            for right in &c {
                let multiplicity = 2 * (left[0] * right[0] + left[1] * right[1]);

                assert!(multiplicity > 0);

                *histogram.entry(multiplicity).or_insert(0u64) += 1;

                total_seeds += multiplicity;
            }
        }

        assert_eq!(histogram, expected);

        assert_eq!(histogram.values().sum::<u64>(), 2_340_900);

        assert_eq!(total_seeds, 1u64 << 32);

        println!(
            "M7D_POINTWISE tick={tick} pairs={} seeds={total_seeds}",
            histogram.values().sum::<u64>()
        );

        for (multiplicity, pairs) in histogram {
            println!("M7D_MULTIPLICITY tick={tick} seeds_per_pair={multiplicity} pairs={pairs}");
        }
    }
}

#[test]
fn vision_m7d_complete_shifted_temporal_distribution() {
    let boundaries = shifted_boundaries();

    let mut histogram = BTreeMap::new();
    let mut classes = 0u64;
    let mut diversity_sum = 0u64;

    for r in 0..RESIDUES {
        for s in 0..RESIDUES {
            if r % 2 != s % 2 {
                continue;
            }

            for displacement in 0..ORBIT {
                let distinct = boundary_union_count(&boundaries[r], &boundaries[s], displacement);

                assert!((1530..=3060).contains(&distinct));

                *histogram.entry(distinct).or_insert(0u64) += 1;

                classes += 1;
                diversity_sum += distinct as u64;
            }
        }
    }

    assert_eq!(classes, 524_288);
    assert_eq!(histogram.len(), 766);
    assert_eq!(histogram.get(&1530), Some(&256));
    assert_eq!(histogram.get(&1532), Some(&512));
    assert_eq!(histogram.get(&1722), Some(&512));
    assert_eq!(histogram.get(&3060), Some(&132_864));
    assert_eq!(diversity_sum, 1_304_686_080);

    let seeds_per_class = 8192u64;

    let total_seeds = classes * seeds_per_class;

    assert_eq!(total_seeds, 1u64 << 32);

    println!("M7D_SHIFTED_ORBIT_CLASSES={classes}");

    println!("M7D_SHIFTED_DIVERSITY_BINS={}", histogram.len());

    println!("M7D_SHIFTED_DIVERSITY_SUM={diversity_sum}");

    println!("M7D_SHIFTED_SEEDS_PER_CLASS={seeds_per_class}");

    println!("M7D_SHIFTED_TOTAL_SEEDS={total_seeds}");

    for (distinct, count) in histogram {
        println!(
            "M7D_TEMPORAL_HIST distinct={distinct} classes={count} seeds={}",
            count * seeds_per_class
        );
    }
}

#[test]
fn vision_m7d_actual_emissions_match_temporal_prediction() {
    let boundaries = shifted_boundaries();

    let mut seeds = vec![
        0u32,
        1,
        0x00004000,
        0x00008000,
        0x12345678,
        0x80008000,
        u32::MAX,
    ];

    let mut state = 0x31415926u32;

    for _ in 0..64 {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);

        seeds.push(state);
    }

    for (recipe_id, cycle, period) in [
        (RecipeId::FixedV1, 256u64, 16u64),
        (RecipeId::ShiftedV1, 255u64, 4096u64),
    ] {
        let model = ClosedForm::new(recipe_id.recipe(), 0).unwrap();

        assert_eq!(model.cycle_ticks(), Some(cycle));

        let records: Vec<_> = (1..=period)
            .map(|index| {
                model
                    .emission_at(NonZeroU64::new(index).unwrap())
                    .unwrap()
                    .unwrap()
            })
            .collect();

        for &seed in &seeds {
            let mut distinct = BTreeSet::new();

            for (i, record) in records.iter().enumerate() {
                assert_eq!(record.tick, (i as u64 + 1) * cycle);

                assert_eq!(record.a, Turn32::ZERO);

                assert_eq!(record.c, Turn32::HALF);

                let pair = wave::sample_landing(record, seed).unwrap();

                let (x, y) = seed_coordinates(seed, record.tick);

                assert_eq!(color_rank(pair.a, 255), Some(K * x / L));

                assert_eq!(color_rank(pair.c, 255), Some(K * y / L));

                distinct.insert(pair.to_bytes());
            }

            let predicted = if cycle == 256 {
                16
            } else {
                predicted_shifted_diversity(&boundaries, seed, cycle)
            };

            assert_eq!(distinct.len(), predicted, "cycle={cycle} seed={seed:08x}");

            println!(
                "M7D_ACTUAL cycle={cycle} seed={seed:08x} distinct={} predicted={predicted}",
                distinct.len()
            );
        }
    }

    assert_eq!(seeds.len(), 71);

    println!("M7D_TEST_SEEDS={}", seeds.len());

    println!("M7D_DIRECT_EMISSION_CHECKS={}", seeds.len() * (16 + 4096));
}
