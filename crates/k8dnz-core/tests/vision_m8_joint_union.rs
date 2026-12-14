#[path = "../../../docs/vision-evidence-m8/m8.3a/joint_union.rs"]
mod joint_union;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2b/output_rank.rs"]
mod output_rank;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/selector.rs"]
mod selector;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use std::collections::{BTreeMap, BTreeSet};

use context::Context;
use joint_union::{JointError, JointIndex};
use output_rank::OutputIndex;
use selector::SelectorLayout;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;

const SEEDS: [u32; 9] = [
    0,
    1,
    0x0000_ffff,
    0x0001_0000,
    0x1234_5678,
    0x7fff_ffff,
    0x8000_0000,
    0x8000_8000,
    0xffff_ffff,
];

type Oracle<T> = BTreeMap<Vec<T>, BTreeMap<u32, Vec<usize>>>;

fn oracle<T: Copy + Ord>(
    sources: &[(u32, Vec<T>)],
    selected: usize,
) -> Oracle<T> {
    let mut table: Oracle<T> = BTreeMap::new();

    for (seed, stream) in sources {
        for mask in 0usize..(1usize << stream.len()) {
            if mask.count_ones() as usize != selected {
                continue;
            }

            let schedule: Vec<usize> = (0..stream.len())
                .filter(|&i| mask & (1usize << i) != 0)
                .map(|i| i + 1)
                .collect();

            let output: Vec<T> = schedule
                .iter()
                .map(|&i| stream[i - 1])
                .collect();

            let witnesses = table.entry(output).or_default();

            match witnesses.get_mut(seed) {
                Some(previous) => {
                    if schedule.as_slice() < previous.as_slice() {
                        *previous = schedule;
                    }
                }
                None => {
                    witnesses.insert(*seed, schedule);
                }
            }
        }
    }

    table
}

fn compare_oracle<T: Copy + Ord + std::fmt::Debug>(
    sources: &[(u32, Vec<T>)],
    selected: usize,
) -> JointIndex<T> {
    let expected = oracle(sources, selected);
    let index = JointIndex::new(sources, selected).unwrap();

    assert_eq!(index.capacity(), expected.len() as u128);
    assert_eq!(index.entries().len(), expected.len());

    let layout = SelectorLayout::new(index.capacity()).unwrap();

    for (rank, (output, witnesses)) in expected.iter().enumerate() {
        let rank = rank as u128;
        let entry = index.unrank(rank).unwrap();

        assert_eq!(&entry.output, output);
        assert_eq!(&entry.witnesses, witnesses);
        assert_eq!(index.rank(output), Some(rank));

        let (&seed, schedule) = witnesses.iter().next().unwrap();

        assert_eq!(
            entry.canonical(),
            Some((seed, schedule.as_slice()))
        );

        let bytes = layout.encode(rank).unwrap();

        assert_eq!(bytes.len(), layout.bytes());
        assert_eq!(layout.decode(&bytes).unwrap(), rank);

        let source = sources
            .iter()
            .find(|(id, _)| *id == seed)
            .unwrap();

        let replay: Vec<T> = schedule
            .iter()
            .map(|&i| source.1[i - 1])
            .collect();

        assert_eq!(&replay, output);
    }

    assert!(index.unrank(index.capacity()).is_none());

    let stats = index.stats();
    let horizon = sources[0].1.len();

    let schedules = (0usize..(1usize << horizon))
        .filter(|mask| mask.count_ones() as usize == selected)
        .count() as u128;

    assert_eq!(
        stats.tagged_schedules,
        schedules * sources.len() as u128
    );

    let mut domains: BTreeMap<u32, BTreeSet<Vec<T>>> =
        BTreeMap::new();

    for (seed, _) in sources {
        let domain = expected
            .iter()
            .filter(|(_, witnesses)| witnesses.contains_key(seed))
            .map(|(output, _)| output.clone())
            .collect();

        domains.insert(*seed, domain);
    }

    let mut total = 0u128;

    for (&seed, domain) in &domains {
        let count = domain.len() as u128;

        assert_eq!(stats.per_seed[&seed], count);
        assert_eq!(stats.equivalent(seed, seed), Some(true));

        total += count;

        for (&other, other_domain) in &domains {
            if seed < other {
                let overlap = domain
                    .intersection(other_domain)
                    .count() as u128;

                assert_eq!(
                    stats.intersections[&(seed, other)],
                    overlap
                );

                assert_eq!(
                    stats.equivalent(seed, other),
                    Some(domain == other_domain)
                );

                assert_eq!(
                    stats.equivalent(other, seed),
                    Some(domain == other_domain)
                );
            }
        }
    }

    assert_eq!(stats.tagged_distinct, total);

    let shared = expected
        .values()
        .filter(|w| w.len() > 1)
        .count() as u128;

    assert_eq!(stats.shared_outputs, shared);

    assert!(
        stats.per_seed.values().copied().max().unwrap()
            <= stats.distinct_outputs
    );

    assert!(stats.distinct_outputs <= stats.tagged_distinct);
    assert!(stats.tagged_distinct <= stats.tagged_schedules);

    assert_eq!(
        stats.within_seed_redundancy()
            + stats.cross_seed_redundancy(),
        stats.tagged_schedules - stats.distinct_outputs
    );

    index
}

fn binary_stream(mask: usize, length: usize) -> Vec<u8> {
    (0..length)
        .map(|i| ((mask >> i) & 1) as u8)
        .collect()
}

#[test]
fn exhaustive_reduced_domains() {
    let mut domains = 0usize;
    let mut targets = 0usize;

    for horizon in 0..=4usize {
        let limit = 1usize << horizon;

        for a in 0..limit {
            for b in 0..limit {
                let sources = vec![
                    (9, binary_stream(a, horizon)),
                    (2, binary_stream(b, horizon)),
                ];

                for selected in 0..=horizon {
                    let index = compare_oracle(&sources, selected);
                    let expected = oracle(&sources, selected);

                    for target in 0..(1usize << selected) {
                        let output = binary_stream(target, selected);

                        assert_eq!(
                            index.rank(&output).is_some(),
                            expected.contains_key(&output)
                        );

                        targets += 1;
                    }

                    domains += 1;
                }
            }
        }
    }

    assert_eq!(domains, 1593);
    assert_eq!(targets, 9021);

    println!("\nM83_REDUCED_DOMAINS={domains}");
    println!("M83_REDUCED_TARGETS={targets}");
    println!("M83_REDUCED_ORACLE=PASS");
}

#[test]
fn higher_order_intersections() {
    let a = vec![
        (0, vec![0u8, 1]),
        (1, vec![1u8, 2]),
        (2, vec![0u8, 2]),
    ];

    let b = vec![
        (0, vec![0u8, 1]),
        (1, vec![0u8, 2]),
        (2, vec![0u8, 3]),
    ];

    let ia = compare_oracle(&a, 1);
    let ib = compare_oracle(&b, 1);

    let sa = ia.stats();
    let sb = ib.stats();

    assert_eq!(sa.per_seed, sb.per_seed);
    assert_eq!(sa.intersections, sb.intersections);

    assert_eq!(ia.capacity(), 3);
    assert_eq!(ib.capacity(), 4);

    assert_eq!(sa.cross_seed_redundancy(), 3);
    assert_eq!(sb.cross_seed_redundancy(), 2);

    assert_eq!(sa.shared_outputs, 3);
    assert_eq!(sb.shared_outputs, 1);

    println!("\nM83_HIGHER_ORDER_OVERLAP=PASS");
}

#[test]
fn canonical_seed_aliases() {
    let sources = vec![
        (9, vec![0u8, 0, 1]),
        (2, vec![0u8, 1, 0]),
        (5, vec![0u8, 0, 1]),
    ];

    let index = compare_oracle(&sources, 2);
    let stats = index.stats();

    assert_eq!(index.capacity(), 3);

    assert_eq!(stats.equivalent(9, 5), Some(true));
    assert_eq!(stats.equivalent(9, 2), Some(false));
    assert_eq!(stats.equivalent(9, 99), None);

    let entry = index.unrank(index.rank(&[0, 1]).unwrap()).unwrap();

    assert_eq!(entry.canonical(), Some((2, &[1usize, 2][..])));
    assert_eq!(entry.witnesses.len(), 3);

    let mut reordered = sources.clone();
    reordered.reverse();

    let other = JointIndex::new(&reordered, 2).unwrap();

    assert_eq!(index.entries(), other.entries());
    assert_eq!(index.stats(), other.stats());

    assert!(index.rank(&[1, 1]).is_none());

    println!("\nM83_CANONICAL_ALIASES=PASS");
}

#[test]
fn invalid_and_boundary_domains() {
    assert_eq!(
        JointIndex::<u8>::new(&[], 0).err(),
        Some(JointError::EmptySeedSet)
    );

    assert_eq!(
        JointIndex::new(&[(1, vec![0u8]), (1, vec![1u8])], 1).err(),
        Some(JointError::DuplicateSeed)
    );

    assert_eq!(
        JointIndex::new(&[(1, vec![0u8]), (2, vec![0u8, 1])], 1).err(),
        Some(JointError::UnequalHorizons)
    );

    assert_eq!(
        JointIndex::new(&[(1, vec![0u8; 17])], 1).err(),
        Some(JointError::UnsupportedHorizon)
    );

    assert_eq!(
        JointIndex::new(&[(1, vec![0u8])], 2).err(),
        Some(JointError::UnsupportedSelection)
    );

    let excessive: Vec<_> = (0..17u32)
        .map(|seed| (seed, vec![0u8]))
        .collect();

    assert_eq!(
        JointIndex::new(&excessive, 1).err(),
        Some(JointError::TooManySeeds)
    );

    let empty = compare_oracle(&[(2, Vec::<u8>::new())], 0);

    assert_eq!(empty.capacity(), 1);
    assert_eq!(empty.rank(&[]), Some(0));

    let layout = SelectorLayout::new(empty.capacity()).unwrap();

    assert_eq!(layout.bytes(), 0);
    assert!(layout.encode(0).unwrap().is_empty());

    let maximum: Vec<_> = (0..16u32)
        .map(|seed| (seed, vec![0u8; 16]))
        .collect();

    let index = JointIndex::new(&maximum, 8).unwrap();
    let stats = index.stats();

    assert_eq!(index.capacity(), 1);
    assert_eq!(stats.tagged_schedules, 205920);
    assert_eq!(stats.tagged_distinct, 16);
    assert_eq!(stats.cross_seed_redundancy(), 15);
    assert_eq!(stats.within_seed_redundancy(), 205904);

    println!("\nM83_BOUNDARY_CONTROLS=PASS");
}

#[test]
fn production_matrix() {
    let recipes = [
        RecipeId::FixedV1,
        RecipeId::ShiftedV1,
    ];

    let horizon = 8usize;
    let mut rows = 0usize;
    let mut configurations = 0usize;

    println!();
    println!(
        "M83_HEADER,recipe,field,h,m,seeds,tagged_schedules,\
         tagged_distinct,joint_distinct,shared_outputs,\
         within_seed_redundancy,cross_seed_redundancy,\
         equivalent_seed_pairs,split_selector_bits,\
         tagged_schedule_bits,tagged_output_bits,\
         joint_bits,joint_bytes"
    );

    for recipe in recipes {
        let recipe_name = match recipe {
            RecipeId::FixedV1 => "fixed-v1",
            RecipeId::ShiftedV1 => "shifted-v1",
        };

        for field in WaveBField::ALL {
            let mut sources = Vec::new();

            for seed in SEEDS {
                let stream = Context::new(recipe, field, seed, horizon)
                    .unwrap()
                    .generate()
                    .unwrap();

                assert_eq!(stream.len(), horizon);

                sources.push((seed, stream));
            }

            configurations += 1;

            for selected in 0..=horizon {
                let index = compare_oracle(&sources, selected);
                let stats = index.stats();

                for (seed, stream) in &sources {
                    let single = OutputIndex::new(stream).unwrap();

                    assert_eq!(
                        stats.per_seed[seed],
                        single.capacity(selected)
                    );
                }

                let mut equivalent = 0usize;

                for &(a, b) in stats.intersections.keys() {
                    if stats.equivalent(a, b) == Some(true) {
                        equivalent += 1;
                    }
                }

                let joint = SelectorLayout::new(
                    stats.distinct_outputs
                ).unwrap();

                let schedule = SelectorLayout::new(
                    stats.tagged_schedules / SEEDS.len() as u128
                ).unwrap();

                let seed_layout = SelectorLayout::new(
                    SEEDS.len() as u128
                ).unwrap();

                let tagged_schedule = SelectorLayout::new(
                    stats.tagged_schedules
                ).unwrap();

                let tagged_output = SelectorLayout::new(
                    stats.tagged_distinct
                ).unwrap();

                let split_bits = seed_layout.bits() + schedule.bits();

                assert!(joint.bits() <= tagged_output.bits());
                assert!(tagged_output.bits() <= tagged_schedule.bits());
                assert!(tagged_schedule.bits() <= split_bits);

                println!(
                    "M83_ROW,{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                    recipe_name,
                    field.id(),
                    horizon,
                    selected,
                    SEEDS.len(),
                    stats.tagged_schedules,
                    stats.tagged_distinct,
                    stats.distinct_outputs,
                    stats.shared_outputs,
                    stats.within_seed_redundancy(),
                    stats.cross_seed_redundancy(),
                    equivalent,
                    split_bits,
                    tagged_schedule.bits(),
                    tagged_output.bits(),
                    joint.bits(),
                    joint.bytes(),
                );

                rows += 1;
            }
        }
    }

    assert_eq!(configurations, 8);
    assert_eq!(rows, 72);

    println!("M83_PRODUCTION_CONFIGURATIONS={configurations}");
    println!("M83_PRODUCTION_ROWS={rows}");
    println!("M83_PRODUCTION_MATRIX=PASS");
}
