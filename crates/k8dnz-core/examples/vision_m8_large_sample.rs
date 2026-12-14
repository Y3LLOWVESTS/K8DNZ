#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use context::Context;
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;
use std::io::{self, Write};

fn main() {
    let mut output = Vec::new();

    for seed in [0u32, 0x12345678] {
        let schedule: Vec<usize> = (1..=128)
            .filter(|&i| {
                if seed == 0 {
                    i % 3 != 0
                } else {
                    i == 1 || i % 3 != 1
                }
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

    assert_eq!(output.len(), 1032);
    io::stdout().write_all(&output).unwrap();
}
