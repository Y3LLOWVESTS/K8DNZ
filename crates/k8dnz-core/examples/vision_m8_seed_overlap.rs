#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use context::{Context, Pair};
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;
use std::collections::BTreeMap;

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

fn common_counts(a: &[Pair], b: &[Pair]) -> Vec<u128> {
    let positions: BTreeMap<Pair, usize> = b
        .iter()
        .copied()
        .enumerate()
        .map(|(i, pair)| (pair, i))
        .collect();

    assert_eq!(positions.len(), b.len());

    let unique_a: std::collections::BTreeSet<_> =
        a.iter().copied().collect();

    assert_eq!(unique_a.len(), a.len());

    let order: Vec<usize> = a
        .iter()
        .filter_map(|pair| positions.get(pair).copied())
        .collect();

    let mut counts = vec![0u128; a.len() + 1];
    counts[0] = 1;

    let mut ways = vec![1u128; order.len()];

    for m in 1..=order.len() {
        counts[m] = ways
            .iter()
            .try_fold(0u128, |sum, &v| sum.checked_add(v))
            .unwrap();

        if counts[m] == 0 || m == order.len() {
            break;
        }

        let mut next = vec![0u128; order.len()];

        for j in 0..order.len() {
            for i in 0..j {
                if order[i] < order[j] {
                    next[j] = next[j]
                        .checked_add(ways[i])
                        .unwrap();
                }
            }
        }

        ways = next;
    }

    counts
}

fn main() {
    let recipe = RecipeId::FixedV1;
    let field = WaveBField::Triangle2;
    let horizon = 128;

    let streams: Vec<Vec<Pair>> = SEEDS
        .iter()
        .map(|&seed| {
            Context::new(recipe, field, seed, horizon)
                .unwrap()
                .generate()
                .unwrap()
        })
        .collect();

    let mut identical = 0;
    let mut reordered = 0;
    let mut partial = 0;
    let mut disjoint = 0;

    println!("K8DNZ M8.3c - Seed overlap");
    println!("recipe=fixed-v1");
    println!("field={}", field.id());
    println!("horizon={horizon}");
    println!();
    println!("seed_a,seed_b,relationship,m1,m2,m16,m64,m65,m128");

    for i in 0..SEEDS.len() {
        for j in i + 1..SEEDS.len() {
            let a = &streams[i];
            let b = &streams[j];

            let counts = common_counts(a, b);

            let relationship = if a == b {
                identical += 1;
                "identical-prefix"
            } else if counts[1] == horizon as u128 {
                reordered += 1;
                "reordered"
            } else if counts[1] > 0 {
                partial += 1;
                "partial"
            } else {
                disjoint += 1;
                "disjoint"
            };

            if counts[1] == 0 {
                continue;
            }

            println!(
                "{:08X},{:08X},{},{},{},{},{},{},{}",
                SEEDS[i],
                SEEDS[j],
                relationship,
                counts[1],
                counts[2],
                counts[16],
                counts[64],
                counts[65],
                counts[128],
            );
        }
    }

    println!();
    println!("seed_pairs={}", SEEDS.len() * (SEEDS.len() - 1) / 2);
    println!("identical_prefixes={identical}");
    println!("reordered_alphabets={reordered}");
    println!("partial_overlaps={partial}");
    println!("disjoint_alphabets={disjoint}");
}
