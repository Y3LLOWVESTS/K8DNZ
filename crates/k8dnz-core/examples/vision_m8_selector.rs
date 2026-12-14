#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2a/combinatorial.rs"]
mod combinatorial;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2b/output_rank.rs"]
mod output_rank;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/selector.rs"]
mod selector;

#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use std::fs::File;
use std::io::{Read, Write};

use combinatorial::Colex;
use context::{Context, Pair, MAX_HORIZON};
use output_rank::OutputIndex;
use selector::SelectorLayout;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;

#[derive(Clone, Copy)]
enum Mode {
    Colex,
    Lex,
}

fn read_bounded(
    path: &str,
    maximum: usize,
) -> Result<Vec<u8>, String> {
    let file = File::open(path)
        .map_err(|e| format!("open {path}: {e}"))?;

    let mut bytes = Vec::new();

    file.take((maximum + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("read {path}: {e}"))?;

    if bytes.len() > maximum {
        return Err("input exceeds permitted size".into());
    }

    Ok(bytes)
}

fn parse_pairs(bytes: &[u8]) -> Result<Vec<Pair>, String> {
    if bytes.len() % 6 != 0 {
        return Err("RGB input must contain complete six-byte pairs".into());
    }

    Ok(bytes.chunks_exact(6)
        .map(|chunk| {
            let mut pair = [0u8; 6];
            pair.copy_from_slice(chunk);
            pair
        })
        .collect())
}

fn flatten(pairs: &[Pair]) -> Vec<u8> {
    pairs.iter()
        .flat_map(|pair| pair.iter().copied())
        .collect()
}

fn execute(args: &[String]) -> Result<Vec<u8>, String> {
    if args.len() != 8 {
        return Err(
            "usage: vision_m8_selector \
             <sample|encode|decode> <colex|lex> \
             <recipe> <field> <decimal-seed> \
             <horizon> <selected> <schedule-or-file>"
                .into()
        );
    }

    let mode = match args[1].as_str() {
        "colex" => Mode::Colex,
        "lex" => Mode::Lex,
        _ => return Err("unknown ranking mode".into()),
    };

    let recipe = match args[2].as_str() {
        "fixed-v1" => RecipeId::FixedV1,
        "shifted-v1" => RecipeId::ShiftedV1,
        _ => return Err("unknown recipe".into()),
    };

    let field = WaveBField::ALL
        .into_iter()
        .find(|field| field.id() == args[3].as_str())
        .ok_or_else(|| "unknown field".to_string())?;

    let seed = args[4].parse::<u32>()
        .map_err(|_| "invalid decimal seed".to_string())?;

    let horizon = args[5].parse::<usize>()
        .map_err(|_| "invalid horizon".to_string())?;

    let selected = args[6].parse::<usize>()
        .map_err(|_| "invalid selection count".to_string())?;

    if horizon > MAX_HORIZON || selected > horizon {
        return Err("unsupported horizon or selection count".into());
    }

    let context = Context::new(recipe, field, seed, horizon)?;

    if args[0] == "sample" {
        let schedule = if args[7] == "-" {
            Vec::new()
        } else {
            args[7]
                .split(',')
                .map(|s| {
                    s.parse::<usize>()
                        .map_err(|_| "invalid schedule".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        if schedule.len() != selected {
            return Err("incorrect schedule length".into());
        }

        return Ok(flatten(&context.replay(&schedule)?));
    }

    let source = context.generate()?;

    let colex = Colex::new(horizon)
        .map_err(|e| format!("{e:?}"))?;

    let lex = OutputIndex::new(&source)
        .map_err(|e| format!("{e:?}"))?;

    let capacity = match mode {
        Mode::Colex => colex.capacity(selected)
            .map_err(|e| format!("{e:?}"))?,
        Mode::Lex => lex.capacity(selected),
    };

    let layout = SelectorLayout::new(capacity)
        .map_err(|e| format!("{e:?}"))?;

    match args[0].as_str() {
        "encode" => {
            let bytes = read_bounded(&args[7], selected * 6)?;

            let target = parse_pairs(&bytes)?;

            if target.len() != selected {
                return Err("incorrect RGB input length".into());
            }

            let ranked = lex.rank(&target)
                .map_err(|e| format!("{e:?}"))?;

            let rank = match mode {
                Mode::Colex => colex.rank(&ranked.schedule)
                    .map_err(|e| format!("{e:?}"))?,
                Mode::Lex => ranked.rank,
            };

            layout.encode(rank)
                .map_err(|e| format!("{e:?}"))
        }

        "decode" => {
            let bytes = read_bounded(&args[7], 16)?;

            let rank = layout.decode(&bytes)
                .map_err(|e| format!("{e:?}"))?;

            let schedule = match mode {
                Mode::Colex => colex.unrank(selected, rank)
                    .map_err(|e| format!("{e:?}"))?,

                Mode::Lex => {
                    let decoded = lex.unrank(selected, rank)
                        .map_err(|e| format!("{e:?}"))?;

                    let direct = context.replay(&decoded.schedule)?;

                    if direct != decoded.output {
                        return Err("output reconstruction mismatch".into());
                    }

                    decoded.schedule
                }
            };

            Ok(flatten(&context.replay(&schedule)?))
        }

        _ => Err("unknown action".into()),
    }
}

fn main() {
    let args: Vec<String> =
        std::env::args().skip(1).collect();

    match execute(&args) {
        Ok(bytes) => {
            let stdout = std::io::stdout();
            let mut writer = stdout.lock();

            if let Err(error) = writer
                .write_all(&bytes)
                .and_then(|_| writer.flush())
            {
                eprintln!("output error: {error}");
                std::process::exit(1);
            }
        }

        Err(error) => {
            eprintln!("selector error: {error}");
            std::process::exit(2);
        }
    }
}
