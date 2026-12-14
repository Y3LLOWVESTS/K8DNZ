#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use context::Context;
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;
use std::io::{self, Write};

fn main() {
    let seeds: [u32; 10] = [
        0,
        1,
        0x0000ffff,
        0x00010000,
        0x12345678,
        0x7fffffff,
        0x80000000,
        0x80008000,
        0xffffffff,
        0,
    ];

    let mut output = Vec::new();

    for (block, &seed) in seeds.iter().enumerate() {
        let schedule: Vec<usize> = (1..=128)
            .filter(|&i| {
                (i * 3 + block * 17) % 128 >= 42
            })
            .collect();

        assert_eq!(schedule.len(), 86);

        let pairs = Context::new(
            RecipeId::FixedV1,
            WaveBField::Triangle2,
            seed,
            128,
        )
        .unwrap()
        .replay(&schedule)
        .unwrap();

        output.extend(pairs.iter().flatten().copied());
    }

    assert_eq!(output.len(), 5160);
    io::stdout().write_all(&output).unwrap();
}
