use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;

use k8dnz_core::vision::math::{ClosedForm, WaveSequenceError, WaveSequenceIndex};

use k8dnz_core::vision::wave_field as wave;

use k8dnz_core::vision::{VisionError, VisionMachine};

const ALIAS: u32 = 0x8000_8000;

fn pair_at(model: &ClosedForm, emission: u64, seed: u32) -> [u8; 6] {
    let record = model
        .emission_at(NonZeroU64::new(emission).unwrap())
        .unwrap()
        .unwrap();

    wave::sample_landing(&record, seed).unwrap().to_bytes()
}

#[test]
fn vision_m7e_exact_capacities() {
    let fixtures = [
        (1, 2_340_900, 2_340_900),
        (2, 9_363_600, 9_363_600),
        (4, 37_454_400, 37_454_400),
        (7, 114_704_100, 108_855_900),
        (8, 149_817_600, 139_420_800),
        (16, 149_817_600, 505_699_200),
        (32, 149_817_600, 1_835_954_468),
        (64, 149_817_600, 2_146_875_248),
        (65, 149_817_600, 2_147_331_548),
        (66, 149_817_600, 2_147_483_648),
    ];

    for (n, expected_fixed, expected_shifted) in fixtures {
        let fixed = WaveSequenceIndex::new(RecipeId::FixedV1, n).unwrap();

        let shifted = WaveSequenceIndex::new(RecipeId::ShiftedV1, n).unwrap();

        assert_eq!(fixed.sequence_count(), expected_fixed);

        assert_eq!(shifted.sequence_count(), expected_shifted);

        println!(
            "M7E_CAPACITY n={} fixed={} shifted={}",
            n,
            fixed.sequence_count(),
            shifted.sequence_count()
        );
    }

    let fixed = WaveSequenceIndex::new(RecipeId::FixedV1, 4096).unwrap();

    let shifted = WaveSequenceIndex::new(RecipeId::ShiftedV1, 4096).unwrap();

    assert_eq!(fixed.length(), 4096);
    assert_eq!(fixed.effective_length(), 8);
    assert_eq!(fixed.class_count(), 12_240);
    assert_eq!(fixed.selector_bits(), 28);

    assert_eq!(shifted.length(), 4096);
    assert_eq!(shifted.effective_length(), 66);
    assert_eq!(shifted.class_count(), 65_536);
    assert_eq!(shifted.selector_bits(), 31);
}

#[test]
fn vision_m7e_empty_prefix_and_clock_limits() {
    for recipe in [RecipeId::FixedV1, RecipeId::ShiftedV1] {
        let index = WaveSequenceIndex::new(recipe, 0).unwrap();

        assert_eq!(index.sequence_count(), 1);
        assert_eq!(index.selector_bits(), 0);
        assert_eq!(index.rank_for_seed(0), 0);
        assert_eq!(index.rank_for_seed(u32::MAX), 0);
        assert_eq!(index.seed_for_rank(0), Some(0));
        assert_eq!(index.seed_for_rank(1), None);
        assert_eq!(index.seed_for_rank(u64::MAX), None);

        let maximum = u64::MAX / index.cycle_ticks();

        assert!(WaveSequenceIndex::new(recipe, maximum).is_ok());

        assert!(matches!(
            WaveSequenceIndex::new(recipe, maximum + 1),
            Err(WaveSequenceError::Model(VisionError::ClockOverflow))
        ));
    }
}

#[test]
fn vision_m7e_exhaustive_first_emission_selectors() {
    for recipe in [RecipeId::FixedV1, RecipeId::ShiftedV1] {
        let index = WaveSequenceIndex::new(recipe, 1).unwrap();

        assert_eq!(index.sequence_count(), 2_340_900);

        for selector in 0..index.sequence_count() {
            let seed = index.seed_for_rank(selector).unwrap();

            assert_eq!(index.rank_for_seed(seed), selector);
        }

        println!(
            "M7E_EXHAUSTIVE recipe={:?} selectors={}",
            recipe,
            index.sequence_count()
        );
    }
}

#[test]
fn vision_m7e_large_family_rank_unrank() {
    let fixtures = [
        (RecipeId::FixedV1, 4),
        (RecipeId::FixedV1, 8),
        (RecipeId::ShiftedV1, 8),
        (RecipeId::ShiftedV1, 32),
        (RecipeId::ShiftedV1, 65),
        (RecipeId::ShiftedV1, 66),
    ];

    for (recipe, n) in fixtures {
        let index = WaveSequenceIndex::new(recipe, n).unwrap();

        let count = index.sequence_count();

        assert_eq!(index.seed_for_rank(count), None);
        assert_eq!(index.seed_for_rank(u64::MAX), None);

        for i in 0..=65_536u64 {
            let selector = i * (count - 1) / 65_536;

            let seed = index.seed_for_rank(selector).unwrap();

            assert_eq!(index.rank_for_seed(seed), selector);

            assert_eq!(index.rank_for_seed(seed ^ ALIAS), selector);

            assert_eq!(index.canonical_seed(seed), seed);

            assert!(seed < (seed ^ ALIAS));
        }

        println!("M7E_LARGE_FAMILY recipe={:?} n={} probes=65537", recipe, n);
    }
}

#[test]
fn vision_m7e_forward_prefix_equivalence() {
    let seeds = [
        0,
        1,
        0x0000_4000,
        0x1234_5678,
        0x7fff_ffff,
        0x8000_8000,
        0xabcd_ef01,
        u32::MAX,
    ];

    for recipe in [RecipeId::FixedV1, RecipeId::ShiftedV1] {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for n in [1, 2, 4, 8, 16, 32, 65, 66] {
            let index = WaveSequenceIndex::new(recipe, n).unwrap();

            for seed in seeds {
                let selector = index.rank_for_seed(seed);

                let canonical = index.seed_for_rank(selector).unwrap();

                for emission in 1..=n {
                    assert_eq!(
                        pair_at(&model, emission, seed),
                        pair_at(&model, emission, canonical),
                        "recipe={recipe:?} n={n} seed={seed:08x} emission={emission}"
                    );
                }
            }
        }
    }
}

#[test]
fn vision_m7e_actual_motion_replay() {
    let fixtures = [(RecipeId::FixedV1, 8), (RecipeId::ShiftedV1, 66)];

    for (recipe, n) in fixtures {
        let index = WaveSequenceIndex::new(recipe, n).unwrap();

        for seed in [0, 1, 0x1234_5678, u32::MAX] {
            let canonical = index.canonical_seed(seed);

            let mut machine = VisionMachine::new(recipe.recipe(), seed).unwrap();

            let mut replay = VisionMachine::new(recipe.recipe(), canonical).unwrap();

            let mut emissions = 0u64;

            let final_tick = index.cycle_ticks() * n;

            for tick in 1..=final_tick {
                let original_record = machine.step().unwrap();

                let replay_record = replay.step().unwrap();

                assert_eq!(original_record.tick, tick);
                assert_eq!(replay_record.tick, tick);

                assert_eq!(original_record.a, replay_record.a);
                assert_eq!(original_record.c, replay_record.c);

                let original_pair = wave::sample_landing(&original_record, seed);

                let replay_pair = wave::sample_landing(&replay_record, canonical);

                assert_eq!(original_pair, replay_pair);

                if original_pair.is_some() {
                    emissions += 1;
                }
            }

            assert_eq!(emissions, n);
        }
    }

    println!("M7E_ACTUAL_MOTION_REPLAY=PASS");
}

#[test]
fn vision_m7e_saturated_period_equivalence() {
    let fixtures = [(RecipeId::FixedV1, 8, 16), (RecipeId::ShiftedV1, 66, 4096)];

    for (recipe, saturation, period) in fixtures {
        let index = WaveSequenceIndex::new(recipe, saturation).unwrap();

        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for seed in [0, 1, 0x1234_5678, 0xabcd_ef01, u32::MAX] {
            let canonical = index.canonical_seed(seed);

            for emission in 1..=period {
                assert_eq!(
                    pair_at(&model, emission, seed),
                    pair_at(&model, emission, canonical)
                );
            }
        }

        println!(
            "M7E_SATURATION recipe={:?} prefix={} period={}",
            recipe, saturation, period
        );
    }
}

#[test]
fn vision_m7e_prefix_is_not_always_full_equivalence() {
    let recipe = RecipeId::FixedV1;

    let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

    let index = WaveSequenceIndex::new(recipe, 1).unwrap();

    let mut witness = false;

    for seed in 0..4096u32 {
        let canonical = index.canonical_seed(seed);

        assert_eq!(pair_at(&model, 1, seed), pair_at(&model, 1, canonical));

        if (2..=16).any(|n| pair_at(&model, n, seed) != pair_at(&model, n, canonical)) {
            witness = true;

            println!(
                "M7E_PREFIX_WITNESS seed={:08x} canonical={:08x}",
                seed, canonical
            );

            break;
        }
    }

    assert!(witness);
}
