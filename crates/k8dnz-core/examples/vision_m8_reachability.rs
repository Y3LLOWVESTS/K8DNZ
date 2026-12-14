#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use context::{Context, Pair};

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::PathBuf;

const HORIZON: usize = 128;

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

type Sources = Vec<(u32, Vec<Pair>)>;

fn context(seed: u32) -> Result<Context, String> {
    Context::new(
        RecipeId::FixedV1,
        WaveBField::Triangle2,
        seed,
        HORIZON,
    )
}

fn flatten(pairs: &[Pair]) -> Vec<u8> {
    pairs.iter().flatten().copied().collect()
}

fn native(
    seed: u32,
    schedule: &[usize],
) -> Result<Vec<u8>, String> {
    Ok(flatten(&context(seed)?.replay(schedule)?))
}

fn rim_compatible(pair: &Pair) -> bool {
    pair.chunks_exact(3).all(|rgb| {
        rgb.contains(&0) && rgb.contains(&255)
    })
}

fn greedy_witness<T: Eq>(
    source: &[T],
    target: &[T],
) -> Vec<usize> {
    let mut schedule = Vec::with_capacity(target.len());

    for (i, symbol) in source.iter().enumerate() {
        if schedule.len() == target.len() {
            break;
        }

        if symbol == &target[schedule.len()] {
            schedule.push(i + 1);
        }
    }

    schedule
}

fn probe(
    label: &str,
    raw: &[u8],
    sources: &Sources,
    alphabet: &BTreeSet<Pair>,
    expected: Option<bool>,
) -> Result<(usize, usize), String> {
    if raw.is_empty()
        || raw.len() % 6 != 0
        || raw.len() / 6 > HORIZON
    {
        return Err(format!(
            "{label}: unsupported input length {}",
            raw.len()
        ));
    }

    let target: Vec<Pair> = raw
        .chunks_exact(6)
        .map(|chunk| chunk.try_into().unwrap())
        .collect();

    let alphabet_hits = target.iter()
        .filter(|pair| alphabet.contains(*pair))
        .count();

    let rim_hits = target.iter()
        .filter(|pair| rim_compatible(pair))
        .count();

    let mut supporting = 0usize;
    let mut best_prefix = 0usize;

    for (seed, stream) in sources {
        let schedule = greedy_witness(stream, &target);

        best_prefix = best_prefix.max(schedule.len());

        if schedule.len() != target.len() {
            continue;
        }

        let replayed = context(*seed)?.replay(&schedule)?;

        if flatten(&replayed).as_slice() != raw {
            return Err(format!(
                "{label}: replay mismatch for seed {seed:08X}"
            ));
        }

        supporting += 1;
    }

    let reachable = supporting != 0;

    let status = if reachable {
        "REACHABLE"
    } else {
        "UNREACHABLE"
    };

    println!(
        "case={label} bytes={} pairs={} \
         supporting_seeds={supporting} \
         best_prefix={best_prefix} \
         alphabet_hits={alphabet_hits} \
         rim_hits={rim_hits} status={status}",
        raw.len(),
        target.len(),
    );

    if let Some(wanted) = expected {
        if reachable != wanted {
            return Err(format!(
                "{label}: unexpected reachability result"
            ));
        }
    }

    Ok((supporting, best_prefix))
}

fn digest_control() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(96);

    for counter in 0u32..3 {
        let mut hasher = blake3::Hasher::new();

        hasher.update(b"K8DNZ-M8.4A-INDEPENDENT-CONTROL");
        hasher.update(&counter.to_be_bytes());

        bytes.extend_from_slice(
            hasher.finalize().as_bytes()
        );
    }

    bytes
}

fn run() -> Result<(), String> {
    let external = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("text/Genesis1.txt")
        });

    let mut sources = Sources::new();
    let mut alphabet = BTreeSet::<Pair>::new();

    for seed in SEEDS {
        let stream = context(seed)?.generate()?;

        if stream.len() != HORIZON {
            return Err("source length mismatch".into());
        }

        if !stream.iter().all(rim_compatible) {
            return Err("unexpected rim color structure".into());
        }

        alphabet.extend(stream.iter().copied());
        sources.push((seed, stream));
    }

    println!("MILESTONE=M8.4a");
    println!(
        "recipe=fixed-v1 field=wave-b-beta2 \
         horizon={HORIZON} seeds={}",
        SEEDS.len()
    );
    println!("union_alphabet={}", alphabet.len());

    let known_schedule: Vec<usize> =
        (8..=128).step_by(8).collect();

    let known = native(0, &known_schedule)?;

    probe(
        "native_known",
        &known,
        &sources,
        &alphabet,
        Some(true),
    )?;

    let holdout_a_schedule: Vec<usize> =
        (3..=123).step_by(8).collect();

    let holdout_a = native(1, &holdout_a_schedule)?;

    probe(
        "native_holdout_a",
        &holdout_a,
        &sources,
        &alphabet,
        Some(true),
    )?;

    let holdout_b_schedule: Vec<usize> = (1..=128)
        .filter(|&i| (5 * i + 29) % 128 >= 42)
        .collect();

    if holdout_b_schedule.len() != 86 {
        return Err("holdout schedule length mismatch".into());
    }

    let holdout_b =
        native(0x12345678, &holdout_b_schedule)?;

    probe(
        "native_holdout_b",
        &holdout_b,
        &sources,
        &alphabet,
        Some(true),
    )?;

    let absent: Pair = (1..=(alphabet.len() as u64 + 1))
        .map(|n| {
            let bytes = n.to_be_bytes();
            <[u8; 6]>::try_from(&bytes[2..]).unwrap()
        })
        .find(|pair| !alphabet.contains(pair))
        .ok_or_else(|| "absent-pair search failed".to_string())?;

    let mut impossible = known.clone();
    let last = impossible.len() - 6;

    impossible[last..].copy_from_slice(&absent);

    let (_, prefix) = probe(
        "impossible_final_pair",
        &impossible,
        &sources,
        &alphabet,
        Some(false),
    )?;

    if prefix != 15 {
        return Err("negative-control prefix mismatch".into());
    }

    probe(
        "zero_bytes",
        &[0u8; 96],
        &sources,
        &alphabet,
        Some(false),
    )?;

    probe(
        "digest_control",
        &digest_control(),
        &sources,
        &alphabet,
        None,
    )?;

    let mut external_count = 0usize;

    match File::open(&external) {
        Ok(file) => {
            let mut bytes = Vec::with_capacity(516);

            file.take(516)
                .read_to_end(&mut bytes)
                .map_err(|e| e.to_string())?;

            println!("external_source={}", external.display());

            for length in [96usize, 516] {
                if bytes.len() < length {
                    println!(
                        "case=external_{length} \
                         status=SKIPPED_SHORT_FILE"
                    );
                    continue;
                }

                let sample = &bytes[..length];

                println!(
                    "external_{length}_blake3={}",
                    blake3::hash(sample).to_hex()
                );

                probe(
                    &format!("external_{length}"),
                    sample,
                    &sources,
                    &alphabet,
                    None,
                )?;

                external_count += 1;
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            println!(
                "external_source={} \
                 status=SKIPPED_MISSING_EXTERNAL_FILE",
                external.display()
            );
        }
        Err(e) => {
            return Err(format!(
                "{}: {e}",
                external.display()
            ));
        }
    }

    println!("NATIVE_CONTROLS=PASS");
    println!("NEGATIVE_CONTROLS=PASS");
    println!("EXTERNAL_CASES_EXECUTED={external_count}");
    println!("M8.4a_PROBE=PASS");

    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("M8.4a_PROBE=FAIL: {e}");
        std::process::exit(1);
    }
}
