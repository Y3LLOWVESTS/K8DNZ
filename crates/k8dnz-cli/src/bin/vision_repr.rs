use std::env;
use std::fmt::Debug;
use std::fs::{self, OpenOptions};
use std::io::Write;

use k8dnz_core::vision::math::descriptor::{
    decode_descriptor, encode_sequence, encode_timing, inspect_descriptor, BitLedger, RecipeId,
};

const USAGE: &str = "\
Cadence standalone representation tool

Usage:
  vision_repr encode-timing <input> <output>
  vision_repr encode-sequence <fixed|shifted> <input> <output>
  vision_repr decode <descriptor> <output> <max-output-bytes>
  vision_repr inspect <descriptor>

K8T1 accepts arbitrary binary input.
K8S1 accepts reachable consecutive six-byte RGB pairs.

Output files must not already exist.
Decode requires an explicit reconstructed byte limit.
Neither format includes a checksum.
";

fn explain<E: Debug>(error: E) -> String {
    format!("{error:?}")
}

fn read_file(path: &str) -> Result<Vec<u8>, String> {
    fs::read(path).map_err(|e| format!("cannot read {path}: {e}"))
}

fn write_file(path: &str, bytes: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| format!("cannot create {path}: {e}"))?;

    file.write_all(bytes)
        .map_err(|e| format!("cannot write {path}: {e}"))?;

    file.flush()
        .map_err(|e| format!("cannot flush {path}: {e}"))?;

    Ok(())
}

fn print_ledger(ledger: BitLedger, actual_bytes: usize) -> Result<(), String> {
    let actual_bits = actual_bytes as u128 * 8;

    let accounted_bits = ledger.total_bits();

    if actual_bits != accounted_bits {
        return Err("descriptor bit accounting mismatch".into());
    }

    println!("mode={:?}", ledger.mode);
    println!("item_count={}", ledger.item_count);
    println!("output_bytes={}", ledger.output_bytes);
    println!("output_bits={}", ledger.output_bits());

    println!("format_bits={}", ledger.format_bits);

    println!("recipe_id_bits={}", ledger.recipe_id_bits);

    println!("recipe_parameter_bits=0");
    println!("explicit_seed_bits=0");
    println!("start_position_bits=0");
    println!("mapping_parameter_bits=0");
    println!("schedule_mode_parameter_bits=0");
    println!("block_table_bits=0");

    println!("count_bits={}", ledger.count_bits);

    println!("selection_bits={}", ledger.selection_bits);

    println!("padding_bits={}", ledger.padding_bits);
    println!("residual_bits=0");
    println!("checksum_bits=0");

    println!("accounted_bits={accounted_bits}");
    println!("actual_bits={actual_bits}");
    println!("unaccounted_bits=0");

    println!("descriptor_bytes={}", ledger.total_bytes());

    println!("shared_model_required=true");

    Ok(())
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();

    match args.as_slice() {
        [command] if command == "--help" || command == "-h" => {
            print!("{USAGE}");

            Ok(())
        }

        [command, input, output] if command == "encode-timing" => {
            let source = read_file(input)?;

            let descriptor = encode_timing(&source).map_err(explain)?;

            let ledger = inspect_descriptor(&descriptor).map_err(explain)?;

            write_file(output, &descriptor)?;

            print_ledger(ledger, descriptor.len())
        }

        [command, recipe, input, output] if command == "encode-sequence" => {
            let recipe_id = match recipe.as_str() {
                "fixed" => RecipeId::FixedV1,
                "shifted" => RecipeId::ShiftedV1,
                _ => {
                    return Err("recipe must be fixed or shifted".into());
                }
            };

            let source = read_file(input)?;

            let descriptor = encode_sequence(recipe_id, &source).map_err(explain)?;

            let ledger = inspect_descriptor(&descriptor).map_err(explain)?;

            write_file(output, &descriptor)?;

            print_ledger(ledger, descriptor.len())
        }

        [command, input, output, limit] if command == "decode" => {
            let limit = limit
                .parse::<u64>()
                .map_err(|_| "invalid output byte limit".to_string())?;

            let descriptor = read_file(input)?;

            let decoded = decode_descriptor(&descriptor, limit).map_err(explain)?;

            let ledger = inspect_descriptor(&descriptor).map_err(explain)?;

            write_file(output, &decoded)?;

            print_ledger(ledger, descriptor.len())
        }

        [command, input] if command == "inspect" => {
            let descriptor = read_file(input)?;

            let ledger = inspect_descriptor(&descriptor).map_err(explain)?;

            println!("inspection_scope=framing_and_ledger");

            print_ledger(ledger, descriptor.len())
        }

        _ => Err(USAGE.to_string()),
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("vision_repr: {error}");

        std::process::exit(1);
    }
}
