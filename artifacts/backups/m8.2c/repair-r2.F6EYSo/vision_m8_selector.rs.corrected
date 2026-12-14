#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.1/addressability.rs"]
mod addressability;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2a/combinatorial.rs"]
mod combinatorial;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2b/output_rank.rs"]
mod output_rank;

#[path = "../../../docs/vision-evidence-m8/m8.2c/selector.rs"]
mod selector;

#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use std::collections::{BTreeMap, BTreeSet};

use addressability::{canonical_schedule, distinct_count, replay};
use combinatorial::Colex;
use context::{Context, MAX_HORIZON};
use output_rank::{OutputIndex, Ranked};
use selector::{SelectorError, SelectorLayout};

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;

const RECIPES: [RecipeId; 2] = [
    RecipeId::FixedV1,
    RecipeId::ShiftedV1,
];

const SEEDS: [u32; 9] = [
    0x0000_0000,
    0x0000_0001,
    0x0000_FFFF,
    0x0001_0000,
    0x1234_5678,
    0x7FFF_FFFF,
    0x8000_0000,
    0x8000_8000,
    0xFFFF_FFFF,
];

const HORIZONS: [usize; 5] = [
    8, 16, 32, 64, 128,
];

const SELECTIONS: [usize; 6] = [
    0, 1, 2, 4, 8, 16,
];

fn recipe_name(recipe: RecipeId) -> &'static str {
    match recipe {
        RecipeId::FixedV1 => "fixed-v1",
        RecipeId::ShiftedV1 => "shifted-v1",
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .join("")
}

fn independent_bytes(mut rank: u128, count: usize) -> Vec<u8> {
    let mut result = vec![0u8; count];

    for byte in result.iter_mut().rev() {
        *byte = (rank % 256) as u8;
        rank /= 256;
    }

    assert_eq!(rank, 0);

    result
}

fn checked_roundtrip(
    layout: SelectorLayout,
    rank: u128,
) -> Vec<u8> {
    let bytes = layout.encode(rank).unwrap();

    assert_eq!(bytes.len(), layout.bytes());

    assert_eq!(
        bytes,
        independent_bytes(rank, layout.bytes())
    );

    assert_eq!(layout.decode(&bytes), Ok(rank));

    assert_eq!(
        layout.encode(layout.decode(&bytes).unwrap()),
        Ok(bytes.clone())
    );

    bytes
}

#[test]
fn known_vectors_and_invalid_inputs() {
    println!();

    assert_eq!(
        SelectorLayout::new(0),
        Err(SelectorError::EmptyDomain)
    );

    let singleton = SelectorLayout::new(1).unwrap();

    assert_eq!(singleton.bits(), 0);
    assert_eq!(singleton.bytes(), 0);
    assert_eq!(singleton.padding_bits(), 0);
    assert_eq!(singleton.encode(0), Ok(vec![]));
    assert_eq!(singleton.decode(&[]), Ok(0));

    assert_eq!(
        singleton.encode(1),
        Err(SelectorError::RankOutOfRange)
    );

    assert_eq!(
        singleton.decode(&[0]),
        Err(SelectorError::InvalidLength)
    );

    let layout = SelectorLayout::new(56).unwrap();

    assert_eq!(layout.bits(), 6);
    assert_eq!(layout.bytes(), 1);
    assert_eq!(layout.padding_bits(), 2);

    assert_eq!(layout.encode(27), Ok(vec![0x1b]));
    assert_eq!(layout.decode(&[0x1b]), Ok(27));

    assert_eq!(
        layout.decode(&[0x5b]),
        Err(SelectorError::NonzeroPadding)
    );

    assert_eq!(
        layout.decode(&[56]),
        Err(SelectorError::RankOutOfRange)
    );

    assert_eq!(
        layout.decode(&[]),
        Err(SelectorError::InvalidLength)
    );

    assert_eq!(
        layout.decode(&[0, 27]),
        Err(SelectorError::InvalidLength)
    );

    let multibyte = SelectorLayout::new(1000).unwrap();

    assert_eq!(multibyte.bits(), 10);
    assert_eq!(multibyte.bytes(), 2);
    assert_eq!(multibyte.padding_bits(), 6);

    assert_eq!(
        multibyte.encode(0x0123),
        Ok(vec![0x01, 0x23])
    );

    assert_eq!(
        multibyte.decode(&[0x01, 0x23]),
        Ok(0x0123)
    );

    assert_eq!(
        multibyte.decode(&[0x81, 0x23]),
        Err(SelectorError::NonzeroPadding)
    );

    let full = SelectorLayout::new(u128::MAX).unwrap();

    assert_eq!(full.bits(), 128);
    assert_eq!(full.bytes(), 16);

    assert_eq!(
        full.decode(&[0xff; 16]),
        Err(SelectorError::RankOutOfRange)
    );

    checked_roundtrip(full, u128::MAX - 1);

    println!("M82C_KNOWN_VECTORS=PASS");
    println!("M82C_MALFORMED_CONTROLS=PASS");
}

#[test]
fn exhaustive_byte_domains() {
    println!();

    let mut domains = 0usize;
    let mut valid = 0usize;
    let mut rejected = 0usize;

    for capacity in 1u128..=256 {
        let layout = SelectorLayout::new(capacity).unwrap();

        domains += 1;

        let candidates =
            if capacity == 1 { 1 } else { 256 };

        for candidate in 0usize..candidates {
            let bytes = if capacity == 1 {
                Vec::new()
            } else {
                vec![candidate as u8]
            };

            let rank = candidate as u128;

            if rank < capacity {
                assert_eq!(layout.decode(&bytes), Ok(rank));

                assert_eq!(
                    layout.encode(rank),
                    Ok(bytes)
                );

                valid += 1;
            } else {
                let result = layout.decode(&bytes);

                let expected =
                    if rank >= (1u128 << layout.bits()) {
                        SelectorError::NonzeroPadding
                    } else {
                        SelectorError::RankOutOfRange
                    };

                assert_eq!(result, Err(expected));

                assert_eq!(
                    layout.encode(rank),
                    Err(SelectorError::RankOutOfRange)
                );

                rejected += 1;
            }
        }

        assert_eq!(
            layout.encode(capacity),
            Err(SelectorError::RankOutOfRange)
        );
    }

    assert_eq!(domains, 256);
    assert_eq!(valid, 32896);
    assert_eq!(rejected, 32385);

    println!("M82C_EXHAUSTIVE_BYTE_DOMAINS={domains}");
    println!("M82C_EXHAUSTIVE_VALID_ENCODINGS={valid}");
    println!("M82C_EXHAUSTIVE_REJECTED_ENCODINGS={rejected}");
    println!("M82C_EXHAUSTIVE_BYTE_ORACLE=PASS");
}

#[test]
fn every_integer_width() {
    println!();

    let mut widths = 0usize;

    for bits in 1u32..=128 {
        let capacity = (1u128 << (bits - 1)) + 1;

        let layout = SelectorLayout::new(capacity).unwrap();

        assert_eq!(layout.bits(), bits);

        assert_eq!(
            layout.bytes(),
            ((bits + 7) / 8) as usize
        );

        let ranks = [
            0,
            1,
            capacity / 2,
            capacity - 1,
        ];

        for rank in ranks {
            let bytes = checked_roundtrip(layout, rank);

            let mut extended = bytes.clone();
            extended.push(0);

            assert_eq!(
                layout.decode(&extended),
                Err(SelectorError::InvalidLength)
            );

            assert_eq!(
                layout.decode(&bytes[..bytes.len() - 1]),
                Err(SelectorError::InvalidLength)
            );

            if layout.padding_bits() > 0 {
                let mut corrupted = bytes;
                corrupted[0] |= 0x80;

                assert_eq!(
                    layout.decode(&corrupted),
                    Err(SelectorError::NonzeroPadding)
                );
            }
        }

        assert_eq!(
            layout.encode(capacity),
            Err(SelectorError::RankOutOfRange)
        );

        let invalid = independent_bytes(
            capacity,
            layout.bytes()
        );

        assert_eq!(
            layout.decode(&invalid),
            Err(if u128::BITS - capacity.leading_zeros() > bits {
                SelectorError::NonzeroPadding
            } else {
                SelectorError::RankOutOfRange
            })
        );

        widths += 1;
    }

    let central =
        Colex::new(128).unwrap().capacity(64).unwrap();

    let layout = SelectorLayout::new(central).unwrap();

    assert_eq!(layout.bits(), 125);
    assert_eq!(layout.bytes(), 16);
    assert_eq!(layout.padding_bits(), 3);

    checked_roundtrip(layout, central - 1);

    assert_eq!(widths, 128);

    println!("M82C_INTEGER_WIDTHS={widths}");
    println!("M82C_CENTRAL_SELECTOR_BITS=125");
    println!("M82C_CENTRAL_SELECTOR_BYTES=16");
    println!("M82C_WIDE_BOUNDARIES=PASS");
}

#[test]
fn exhaustive_schedule_and_output_payloads() {
    println!();

    let mut sources = 0usize;
    let mut schedules = 0usize;
    let mut outputs = 0usize;
    let mut collision_domains = 0usize;

    for horizon in 0usize..=8 {
        for source_mask in 0usize..(1usize << horizon) {
            let source: Vec<u8> = (0..horizon)
                .map(|i| ((source_mask >> i) & 1) as u8)
                .collect();

            let colex = Colex::new(horizon).unwrap();

            let lex = OutputIndex::new(&source).unwrap();

            let mut oracle =
                BTreeMap::<Vec<u8>, Vec<usize>>::new();

            for mask in 0usize..(1usize << horizon) {
                let schedule: Vec<usize> = (0..horizon)
                    .filter(|&i| mask & (1usize << i) != 0)
                    .map(|i| i + 1)
                    .collect();

                let target =
                    replay(&source, &schedule).unwrap();

                let selected = schedule.len();

                let layout = SelectorLayout::new(
                    colex.capacity(selected).unwrap()
                )
                .unwrap();

                let rank = colex.rank(&schedule).unwrap();

                let payload =
                    checked_roundtrip(layout, rank);

                let decoded = colex
                    .unrank(
                        selected,
                        layout.decode(&payload).unwrap()
                    )
                    .unwrap();

                assert_eq!(decoded, schedule);

                assert_eq!(
                    replay(&source, &decoded),
                    Some(target.clone())
                );

                match oracle.get_mut(&target) {
                    Some(best) => {
                        if schedule.as_slice() < best.as_slice() {
                            *best = schedule;
                        }
                    }

                    None => {
                        oracle.insert(target, schedule);
                    }
                }

                schedules += 1;
            }

            let mut next_rank = vec![0u128; horizon + 1];

            for (target, expected_schedule) in oracle {
                let selected = target.len();

                let expected = next_rank[selected];

                let layout = SelectorLayout::new(
                    lex.capacity(selected)
                )
                .unwrap();

                let ranked = lex.rank(&target).unwrap();

                assert_eq!(
                    ranked,
                    Ranked {
                        rank: expected,
                        schedule: expected_schedule.clone(),
                    }
                );

                let payload =
                    checked_roundtrip(layout, ranked.rank);

                let decoded = lex
                    .unrank(
                        selected,
                        layout.decode(&payload).unwrap()
                    )
                    .unwrap();

                assert_eq!(decoded.output, target);
                assert_eq!(decoded.schedule, expected_schedule);

                assert_eq!(
                    replay(&source, &decoded.schedule),
                    Some(decoded.output)
                );

                next_rank[selected] += 1;
                outputs += 1;
            }

            for selected in 0..=horizon {
                let distinct = lex.capacity(selected);

                assert_eq!(distinct, next_rank[selected]);

                assert_eq!(
                    distinct_count(&source, selected),
                    Ok(distinct)
                );

                if distinct < colex.capacity(selected).unwrap() {
                    collision_domains += 1;
                }

                let layout =
                    SelectorLayout::new(distinct).unwrap();

                assert_eq!(
                    Some(layout.bits()),
                    lex.selector_bits(selected)
                );
            }

            sources += 1;
        }
    }

    assert_eq!(sources, 511);
    assert_eq!(schedules, 87381);
    assert_eq!(outputs, 19171);
    assert_eq!(collision_domains, 3062);

    println!("M82C_EXHAUSTIVE_SOURCES={sources}");
    println!("M82C_EXHAUSTIVE_SCHEDULE_PAYLOADS={schedules}");
    println!("M82C_EXHAUSTIVE_OUTPUT_PAYLOADS={outputs}");
    println!("M82C_COLLISION_DOMAINS={collision_domains}");
    println!("M82C_SYNTHETIC_ROUNDTRIPS=PASS");
}

#[test]
fn production_matrix() {
    println!();

    let mut configurations = 0usize;
    let mut rows = 0usize;
    let mut primary = 0usize;
    let mut probes = 0usize;
    let mut zero_byte_rows = 0usize;

    println!(
        "M82C_HEADER,recipe,field,seed,horizon,selected,\
         unique_pairs,schedules,distinct_outputs,schedule_bits,\
         output_bits,example_colex_rank,example_output_rank,\
         colex_bytes,output_bytes,colex_hex,output_hex"
    );

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for seed in SEEDS {
                let full = Context::new(
                    recipe,
                    field,
                    seed,
                    MAX_HORIZON,
                )
                .unwrap()
                .generate()
                .unwrap();

                configurations += 1;

                for horizon in HORIZONS {
                    let source = &full[..horizon];

                    let decoder_context = Context::new(
                        recipe,
                        field,
                        seed,
                        horizon,
                    )
                    .unwrap();

                    let decoder_source =
                        decoder_context.generate().unwrap();

                    assert_eq!(source, decoder_source.as_slice());

                    let colex = Colex::new(horizon).unwrap();
                    let decoder_colex = Colex::new(horizon).unwrap();

                    let lex = OutputIndex::new(source).unwrap();

                    let decoder_lex =
                        OutputIndex::new(&decoder_source).unwrap();

                    let unique = source.iter()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .len();

                    assert_eq!(unique, horizon);

                    for selected in SELECTIONS {
                        if selected > horizon {
                            continue;
                        }

                        let schedules =
                            colex.capacity(selected).unwrap();

                        let distinct = lex.capacity(selected);

                        assert_eq!(schedules, distinct);

                        assert_eq!(
                            distinct_count(source, selected),
                            Ok(distinct)
                        );

                        let colex_layout =
                            SelectorLayout::new(schedules).unwrap();

                        let lex_layout =
                            SelectorLayout::new(distinct).unwrap();

                        assert_eq!(
                            colex.selector_bits(selected),
                            Ok(colex_layout.bits())
                        );

                        assert_eq!(
                            lex.selector_bits(selected),
                            Some(lex_layout.bits())
                        );

                        let supplied: Vec<usize> =
                            if selected == 0 {
                                Vec::new()
                            } else {
                                (1..=selected)
                                    .map(|i| i * horizon / selected)
                                    .collect()
                            };

                        let target =
                            replay(source, &supplied).unwrap();

                        let ranked =
                            lex.rank(&target).unwrap();

                        assert_eq!(ranked.schedule, supplied);

                        let colex_rank =
                            colex.rank(&ranked.schedule).unwrap();

                        let colex_payload =
                            checked_roundtrip(colex_layout, colex_rank);

                        let lex_payload =
                            checked_roundtrip(lex_layout, ranked.rank);

                        let decoder_colex_layout =
                            SelectorLayout::new(
                                decoder_colex.capacity(selected).unwrap()
                            )
                            .unwrap();

                        let decoder_lex_layout =
                            SelectorLayout::new(
                                decoder_lex.capacity(selected)
                            )
                            .unwrap();

                        let schedule = decoder_colex
                            .unrank(
                                selected,
                                decoder_colex_layout
                                    .decode(&colex_payload)
                                    .unwrap(),
                            )
                            .unwrap();

                        assert_eq!(
                            decoder_context.replay(&schedule).unwrap(),
                            target
                        );

                        let decoded = decoder_lex
                            .unrank(
                                selected,
                                decoder_lex_layout
                                    .decode(&lex_payload)
                                    .unwrap(),
                            )
                            .unwrap();

                        assert_eq!(decoded.output, target);

                        assert_eq!(
                            decoder_context
                                .replay(&decoded.schedule)
                                .unwrap(),
                            target
                        );

                        primary += 2;

                        let mut ranks = BTreeSet::new();

                        ranks.insert(0);
                        ranks.insert(distinct / 2);
                        ranks.insert(distinct - 1);

                        if distinct > 1 {
                            ranks.insert(1);
                            ranks.insert(distinct - 2);
                        }

                        for rank in ranks {
                            let schedule_bytes =
                                checked_roundtrip(colex_layout, rank);

                            let output_bytes =
                                checked_roundtrip(lex_layout, rank);

                            let schedule = decoder_colex
                                .unrank(
                                    selected,
                                    decoder_colex_layout
                                        .decode(&schedule_bytes)
                                        .unwrap(),
                                )
                                .unwrap();

                            assert_eq!(colex.rank(&schedule), Ok(rank));

                            assert_eq!(
                                decoder_context.replay(&schedule).unwrap(),
                                replay(source, &schedule).unwrap()
                            );

                            let decoded = decoder_lex
                                .unrank(
                                    selected,
                                    decoder_lex_layout
                                        .decode(&output_bytes)
                                        .unwrap(),
                                )
                                .unwrap();

                            assert_eq!(
                                lex.rank(&decoded.output),
                                Ok(Ranked {
                                    rank,
                                    schedule: decoded.schedule.clone(),
                                })
                            );

                            assert_eq!(
                                canonical_schedule(
                                    source,
                                    &decoded.output
                                ),
                                Some(decoded.schedule.clone())
                            );

                            assert_eq!(
                                decoder_context
                                    .replay(&decoded.schedule)
                                    .unwrap(),
                                decoded.output
                            );

                            probes += 2;
                        }

                        assert_eq!(
                            colex_layout.encode(schedules),
                            Err(SelectorError::RankOutOfRange)
                        );

                        assert_eq!(
                            lex_layout.encode(distinct),
                            Err(SelectorError::RankOutOfRange)
                        );

                        if colex_payload.is_empty() {
                            assert!(lex_payload.is_empty());
                            zero_byte_rows += 1;
                        }

                        println!(
                            "M82C_ROW,{},{},{:08x},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                            recipe_name(recipe),
                            field.id(),
                            seed,
                            horizon,
                            selected,
                            unique,
                            schedules,
                            distinct,
                            colex_layout.bits(),
                            lex_layout.bits(),
                            colex_rank,
                            ranked.rank,
                            colex_payload.len(),
                            lex_payload.len(),
                            hex(&colex_payload),
                            hex(&lex_payload)
                        );

                        rows += 1;
                    }
                }
            }
        }
    }

    assert_eq!(configurations, 72);
    assert_eq!(rows, 2088);
    assert_eq!(primary, 4176);
    assert_eq!(probes, 16848);
    assert_eq!(zero_byte_rows, 504);

    println!("M82C_CONFIGURATIONS={configurations}");
    println!("M82C_MATRIX_ROWS={rows}");
    println!("M82C_PRIMARY_BINARY_ROUNDTRIPS={primary}");
    println!("M82C_ADDITIONAL_BINARY_PROBES={probes}");
    println!("M82C_ZERO_BYTE_ROWS={zero_byte_rows}");
    println!("M82C_PRODUCTION_MATRIX=PASS");
}
