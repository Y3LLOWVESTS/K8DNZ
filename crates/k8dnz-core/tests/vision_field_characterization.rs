use std::collections::{BTreeMap, BTreeSet};

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::vision::color_at;

const Q: u64 = 1u64 << 32;
const HALF: u32 = 1u32 << 31;
const FIELD_PERIOD: u64 = 4096;
const FIELD_HALF_PERIOD: u64 = FIELD_PERIOD / 2;
const TIME_STEP: u32 = 5 * (1u32 << 20);

fn ceil_div(n: u64, d: u64) -> u64 {
    n / d + u64::from(n % d != 0)
}

fn rgb_at(phase: u32, j: u32, n: u32, tick: u64, seed: u32) -> [u8; 3] {
    let color = color_at(Turn32(phase), j, n, tick, seed).expect("valid surface coordinates");

    [color.r, color.g, color.b]
}

fn pair_at(phase: u32, j: u32, n: u32, tick: u64, seed: u32) -> [u8; 6] {
    let a = rgb_at(phase, j, n, tick, seed);

    let c = rgb_at(phase.wrapping_add(HALF), j, n, tick, seed);

    [a[0], a[1], a[2], c[0], c[1], c[2]]
}

fn brightness_of(rgb: [u8; 3]) -> u8 {
    *rgb.iter().max().unwrap()
}

fn height_shift(j: u32, n: u32) -> u32 {
    ((Q * u64::from(j)) / (4 * u64::from(n))) as u32
}

fn time_shift(tick: u64) -> u32 {
    ((tick % FIELD_PERIOD) as u32).wrapping_mul(TIME_STEP)
}

fn phase_for_hue(hue: u64, j: u32, n: u32) -> u32 {
    (hue as u32).wrapping_sub(height_shift(j, n))
}

fn swap_pair(pair: [u8; 6]) -> [u8; 6] {
    [pair[3], pair[4], pair[5], pair[0], pair[1], pair[2]]
}

fn expected_rank_pair(brightness: u8, rank: u64) -> [u8; 6] {
    let b = u64::from(brightness);

    assert!(rank < 6 * b);

    let sector = rank / b;
    let up = (rank % b) as u8;
    let down = brightness - up;

    let [r, g, blue] = match sector {
        0 => [brightness, up, 0],
        1 => [down, brightness, 0],
        2 => [0, brightness, up],
        3 => [0, down, brightness],
        4 => [up, 0, brightness],
        5 => [brightness, 0, down],
        _ => unreachable!(),
    };

    [
        r,
        g,
        blue,
        brightness - r,
        brightness - g,
        brightness - blue,
    ]
}

#[test]
fn vision_field_exact_surface_alphabet() {
    let n = 127u32;

    let mut total_pairs = 0usize;
    let mut total_boundaries = 0usize;
    let mut global_pairs = BTreeSet::new();

    for brightness in 128u8..=255 {
        let j = u32::from(brightness) - 128;
        let alphabet = 6 * u64::from(brightness);

        let mut slice_pairs = BTreeSet::new();
        let mut covered_hues = 0u64;

        let min_width = Q / alphabet;
        let max_width = ceil_div(Q, alphabet);

        for rank in 0..alphabet {
            let lo = ceil_div(rank * Q, alphabet);

            let hi = ceil_div((rank + 1) * Q, alphabet);

            assert!(lo < hi);
            assert!(hi <= Q);

            let width = hi - lo;

            assert!(width == min_width || width == max_width);

            covered_hues += width;

            let first = pair_at(phase_for_hue(lo, j, n), j, n, 0, 0);

            let last = pair_at(phase_for_hue(hi - 1, j, n), j, n, 0, 0);

            let expected = expected_rank_pair(brightness, rank);

            assert_eq!(
                first, expected,
                "first hue: brightness={brightness}, rank={rank}"
            );

            assert_eq!(
                last, expected,
                "last hue: brightness={brightness}, rank={rank}"
            );

            let previous_hue = (lo + Q - 1) % Q;

            let previous = pair_at(phase_for_hue(previous_hue, j, n), j, n, 0, 0);

            let previous_rank = (rank + alphabet - 1) % alphabet;

            assert_eq!(previous, expected_rank_pair(brightness, previous_rank,));

            assert_ne!(previous, first);

            let a = [first[0], first[1], first[2]];

            let c = [first[3], first[4], first[5]];

            assert_eq!(brightness_of(a), brightness);

            assert_eq!(brightness_of(c), brightness);

            assert_eq!(*a.iter().min().unwrap(), 0);

            assert_eq!(*c.iter().min().unwrap(), 0);

            for channel in 0..3 {
                assert_eq!(
                    u16::from(first[channel]) + u16::from(first[channel + 3]),
                    u16::from(brightness),
                );
            }

            assert_ne!(first, swap_pair(first));

            assert!(
                slice_pairs.insert(first),
                "duplicate within brightness slice"
            );

            assert!(
                global_pairs.insert(first),
                "duplicate across brightness slices"
            );

            total_boundaries += 1;
        }

        assert_eq!(covered_hues, Q);

        assert_eq!(slice_pairs.len(), alphabet as usize);

        total_pairs += slice_pairs.len();
    }

    assert_eq!(total_pairs, 147_072);

    assert_eq!(total_boundaries, 147_072);

    assert_eq!(global_pairs.len(), 147_072);

    println!(
        "M7A_SURFACE brightness_levels=128 \
         distinct_pairs={} boundaries={} \
         boundary_probes={}",
        global_pairs.len(),
        total_boundaries,
        3 * total_boundaries,
    );
}

#[test]
fn vision_field_reference_climb_brightness() {
    let n = 128u32;

    let mut occurrences = BTreeMap::new();

    for j in 0..=n {
        let a = rgb_at(0, j, n, 0, 0);

        let expected = (128 + (127 * j) / n) as u8;

        let actual = brightness_of(a);

        assert_eq!(actual, expected);

        *occurrences.entry(actual).or_insert(0usize) += 1;
    }

    assert_eq!(occurrences.len(), 128);

    assert_eq!(occurrences.get(&128), Some(&2));

    for brightness in 129u8..=255 {
        assert_eq!(occurrences.get(&brightness), Some(&1));
    }

    let total_capacity: usize = occurrences.keys().map(|b| 6 * usize::from(*b)).sum();

    assert_eq!(total_capacity, 147_072);

    println!(
        "M7A_REFERENCE_CLIMB states=129 \
         brightness_levels={} \
         repeated_brightness=128 \
         surface_alphabet={}",
        occurrences.len(),
        total_capacity,
    );
}

#[test]
fn vision_field_phase_time_seed_equivalence() {
    let n = 128u32;
    let seed = 0x1234_5678u32;

    let mut checked = 0usize;
    let mut offsets = BTreeSet::new();

    for tick in 0..FIELD_PERIOD {
        let phase = (tick as u32).wrapping_mul(0x9E37_79B9);

        let shift = time_shift(tick);

        assert!(offsets.insert(shift));

        let delta = phase.rotate_left(13).wrapping_add(0xA5A5_A5A5);

        for j in [0, 1, 32, 64, 127, 128] {
            let baseline = pair_at(phase, j, n, tick, seed);

            let time_as_seed = pair_at(phase, j, n, 0, seed.wrapping_add(shift));

            assert_eq!(baseline, time_as_seed);

            let phase_as_seed = pair_at(0, j, n, tick, seed.wrapping_add(phase));

            assert_eq!(baseline, phase_as_seed);

            let compensated = pair_at(
                phase.wrapping_add(delta),
                j,
                n,
                tick,
                seed.wrapping_sub(delta),
            );

            assert_eq!(baseline, compensated);

            checked += 3;
        }
    }

    assert_eq!(offsets.len(), 4096);

    assert_eq!(checked, 73_728);

    for tick in [0, 1, 4095, u64::MAX - 1, u64::MAX] {
        let baseline = pair_at(u32::MAX, 128, 128, tick, u32::MAX);

        let equivalent = pair_at(
            u32::MAX,
            128,
            128,
            0,
            u32::MAX.wrapping_add(time_shift(tick)),
        );

        assert_eq!(baseline, equivalent);
    }

    println!(
        "M7A_EQUIVALENCE identities={} \
         distinct_time_offsets={} \
         maximum_tick_verified=true",
        checked,
        offsets.len(),
    );
}

#[test]
fn vision_field_exact_temporal_coverage() {
    let n = 127u32;

    let phase = 0x89AB_CDEFu32;
    let seed = 0x1357_9BDFu32;

    let mut total_samples = 0usize;

    for brightness in 128u8..=255 {
        let j = u32::from(brightness) - 128;

        let alphabet = 6 * usize::from(brightness);

        let mut counts = BTreeMap::new();

        for tick in 0..FIELD_PERIOD {
            let pair = pair_at(phase, j, n, tick, seed);

            *counts.entry(pair).or_insert(0usize) += 1;

            total_samples += 1;
        }

        assert_eq!(counts.len(), alphabet, "brightness={brightness}");

        let minimum = FIELD_PERIOD as usize / alphabet;

        let maximum = ceil_div(FIELD_PERIOD, alphabet as u64) as usize;

        let remainder = FIELD_PERIOD as usize % alphabet;

        assert!(counts
            .values()
            .all(|count| { *count == minimum || *count == maximum }));

        if remainder == 0 {
            assert!(counts.values().all(|count| *count == minimum));
        } else {
            let high_count = counts.values().filter(|count| **count == maximum).count();

            assert_eq!(high_count, remainder);
        }

        assert_eq!(counts.values().sum::<usize>(), FIELD_PERIOD as usize);

        if [128, 191, 255].contains(&brightness) {
            println!(
                "M7A_TEMPORAL_SLICE brightness={} \
                 alphabet={} \
                 min_hits={} max_hits={}",
                brightness,
                counts.len(),
                minimum,
                maximum,
            );
        }
    }

    assert_eq!(total_samples, 524_288);

    println!(
        "M7A_TEMPORAL_COVERAGE \
         brightness_levels=128 \
         samples={} \
         complete_coverage=true",
        total_samples,
    );
}

#[test]
fn vision_field_antipodal_temporal_symmetry() {
    let n = 127u32;
    let seed = 42u32;

    let mut checked = 0usize;

    for brightness in 128u8..=255 {
        let j = u32::from(brightness) - 128;

        for phase in [0, 1, 0x1234_5678, HALF, u32::MAX] {
            for tick in [0, 1, 2047, 2048, 4095, u64::MAX - FIELD_PERIOD] {
                let original = pair_at(phase, j, n, tick, seed);

                let antipodal = pair_at(phase.wrapping_add(HALF), j, n, tick, seed);

                let half_time = pair_at(phase, j, n, tick + FIELD_HALF_PERIOD, seed);

                let half_seed = pair_at(phase, j, n, tick, seed.wrapping_add(HALF));

                let full_time = pair_at(phase, j, n, tick + FIELD_PERIOD, seed);

                let swapped = swap_pair(original);

                assert_eq!(antipodal, swapped);
                assert_eq!(half_time, swapped);
                assert_eq!(half_seed, swapped);

                assert_eq!(full_time, original);

                assert_ne!(original, swapped);

                for channel in 0..3 {
                    let a = i16::from(original[channel]);

                    let c = i16::from(original[channel + 3]);

                    let even_twice = a + c;
                    let odd_twice = a - c;

                    assert_eq!(even_twice, i16::from(brightness));

                    assert_eq!(even_twice + odd_twice, 2 * a);

                    assert_eq!(even_twice - odd_twice, 2 * c);
                }

                checked += 1;
            }
        }
    }

    assert_eq!(checked, 3840);

    println!(
        "M7A_SYMMETRY states={} \
         half_period_swaps=true \
         full_period_repeats=true \
         constant_even_component=true",
        checked,
    );
}

#[test]
fn vision_field_height_alias() {
    let n = 128u32;

    let shift0 = height_shift(0, n);
    let shift1 = height_shift(1, n);

    let delta = shift1.wrapping_sub(shift0);

    let brightness = 128u8;
    let alphabet = 6 * u64::from(brightness);

    let mut checked = 0usize;

    for rank in 0..alphabet {
        let hue = ceil_div(rank * Q, alphabet);

        let phase = hue as u32;

        let at_bottom = pair_at(phase, 0, n, 0, 0);

        let at_next_step = pair_at(phase, 1, n, 0, 0u32.wrapping_sub(delta));

        assert_eq!(at_bottom, at_next_step);

        assert_eq!(at_bottom, expected_rank_pair(brightness, rank,));

        let different_brightness = pair_at(phase, 2, n, 0, 0u32.wrapping_sub(height_shift(2, n)));

        assert_ne!(at_bottom, different_brightness);

        checked += 1;
    }

    assert_eq!(checked, 768);

    println!(
        "M7A_HEIGHT_ALIAS \
         equivalent_slices=0,1 \
         equivalent_pairs={} \
         different_brightness_separable=true",
        checked,
    );
}
