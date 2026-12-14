use std::collections::BTreeSet;
use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::wave_b_field::{seed_pulse, WaveBField};

type Pair = [u8; 6];

const SEEDS: [u32; 9] = [
    0,
    1,
    0x0000ffff,
    0x00010000,
    0x12345678,
    0x7fffffff,
    0x80000000,
    0x80008000,
    0xffffffff,
];

fn generate(
    recipe: RecipeId,
    field: WaveBField,
    seed: u32,
    horizon: u64,
) -> Vec<Pair> {
    let model = ClosedForm::new(recipe.recipe(), seed).unwrap();

    (1..=horizon)
        .map(|n| {
            let record = model
                .emission_at(NonZeroU64::new(n).unwrap())
                .unwrap()
                .unwrap();

            field
                .sample_landing(&record, seed)
                .unwrap()
                .to_bytes()
        })
        .collect()
}

fn hex(pair: &Pair) -> String {
    pair.iter()
        .map(|v| format!("{v:02X}"))
        .collect::<Vec<_>>()
        .join("")
}

fn main() {
    println!("K8DNZ M8.3c.2 - Temporal seed symmetry");

    for (name, recipe) in [
        ("fixed-v1", RecipeId::FixedV1),
        ("shifted-v1", RecipeId::ShiftedV1),
    ] {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();
        let cycle = model.cycle_ticks().unwrap();

        println!();
        println!("recipe={name}");
        println!("cycle_ticks={cycle}");
        println!("tick_128={}", cycle * 128);
        println!("tick_129={}", cycle * 129);
        println!("pulse_128={}", seed_pulse(cycle * 128));
        println!("pulse_129={}", seed_pulse(cycle * 129));

        for field in WaveBField::ALL {
            let streams: Vec<Vec<Pair>> = SEEDS
                .iter()
                .map(|&seed| generate(recipe, field, seed, 129))
                .collect();

            let distinct_128 = streams
                .iter()
                .map(|s| &s[..128])
                .collect::<BTreeSet<_>>()
                .len();

            let distinct_129 = streams
                .iter()
                .map(|s| &s[..129])
                .collect::<BTreeSet<_>>()
                .len();

            let a = &streams[0];
            let b = &streams[7];

            let first_difference = a
                .iter()
                .zip(b.iter())
                .position(|(x, y)| x != y)
                .map(|i| i + 1);

            let difference = first_difference
                .map(|n| n.to_string())
                .unwrap_or_else(|| "none".to_string());

            println!();
            println!("field={}", field.id());
            println!("distinct_128={distinct_128}");
            println!("distinct_129={distinct_129}");
            println!("alias_first_difference={difference}");
            println!("seed_00000000_pair129={}", hex(&a[128]));
            println!("seed_80008000_pair129={}", hex(&b[128]));
        }
    }
}
