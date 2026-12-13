use std::num::NonZeroU64;

use crate::fixed::turn32::Turn32;

use super::math::ClosedForm;
use super::{wave_field as wave, MotionEvent, Stage, VisionMachine, VisionRecipe};

#[test]
fn vision_m7c_golden_pairs_and_orientation() {
    assert_eq!(wave::FIELD_ID, "wave-a-v1");

    let recipe = VisionRecipe::fixed_v1();

    let model = ClosedForm::new(recipe, 0).unwrap();

    let record = model
        .emission_at(NonZeroU64::new(1).unwrap())
        .unwrap()
        .unwrap();

    assert_eq!(record.tick, 256);

    let reference = wave::sample_landing(&record, 0).unwrap().to_bytes();

    assert_eq!(reference, [0x00, 0xa0, 0xff, 0xff, 0x5f, 0x00]);

    let identical = wave::sample_landing(&record, 0x00004000).unwrap();

    assert_eq!(identical.to_bytes(), [0xdf, 0x00, 0xff, 0xdf, 0x00, 0xff]);

    assert_ne!(Some(identical), record.event.pair());

    let mut swapped_recipe = recipe;

    swapped_recipe.v_l = Turn32(1 << 25);

    let swapped_model = ClosedForm::new(swapped_recipe, 0).unwrap();

    let swapped = swapped_model
        .emission_at(NonZeroU64::new(1).unwrap())
        .unwrap()
        .unwrap();

    assert_eq!(swapped.tick, record.tick);
    assert_eq!(swapped.a, Turn32::HALF);
    assert_eq!(swapped.c, Turn32::ZERO);

    let seed = 0x12345678;

    let normal_pair = wave::sample_landing(&record, seed).unwrap();

    let swapped_pair = wave::sample_landing(&swapped, seed).unwrap();

    assert_eq!(normal_pair.a, swapped_pair.c);
    assert_eq!(normal_pair.c, swapped_pair.a);

    println!("M7C_REFERENCE_PAIR={reference:02x?}");

    println!("M7C_IDENTICAL_PAIR={:02x?}", identical.to_bytes());
}

#[test]
fn vision_m7c_rejects_missed_and_invalid_landings() {
    let mut lower_miss = VisionRecipe::fixed_v1();

    lower_miss.a0 = lower_miss.a0.wrapping_add(lower_miss.v_a);

    let mut machine = VisionMachine::new(lower_miss, 0).unwrap();

    for _ in 0..512 {
        let record = machine.step().unwrap();

        assert_eq!(record.stage, Stage::Free);

        assert!(wave::sample_landing(&record, 0x12345678).is_none());
    }

    let mut upper_miss = VisionRecipe::fixed_v1();

    upper_miss.v_l = Turn32(upper_miss.v_l.0.wrapping_add(1));

    let mut machine = VisionMachine::new(upper_miss, 0).unwrap();

    for tick in 1..=256 {
        let record = machine.step().unwrap();

        assert!(wave::sample_landing(&record, 0x12345678).is_none());

        if tick == 256 {
            assert_eq!(record.event, MotionEvent::RimMiss);
        }
    }

    assert!(machine.step().is_err());

    let model = ClosedForm::new(VisionRecipe::fixed_v1(), 0).unwrap();

    let record = model
        .emission_at(NonZeroU64::new(1).unwrap())
        .unwrap()
        .unwrap();

    assert!(wave::sample_landing(&record, 0).is_some());

    let mut invalid = record;
    invalid.event = MotionEvent::Advance;
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.stage = Stage::Free;
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.climb_step = Some(127);
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.total_climb_steps = 0;
    invalid.climb_step = Some(0);
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.c = invalid.a;
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.a = Turn32(1);
    invalid.c = invalid.a.wrapping_add(Turn32::HALF);
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.tick = 0;
    assert!(wave::sample_landing(&invalid, 0).is_none());

    let mut invalid = record;
    invalid.cycle = 0;
    assert!(wave::sample_landing(&invalid, 0).is_none());
}
