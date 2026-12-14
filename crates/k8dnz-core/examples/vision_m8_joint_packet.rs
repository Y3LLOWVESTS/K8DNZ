#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/selector.rs"]
mod selector;

#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.3b/joint_automaton.rs"]
mod joint_automaton;

use context::{Context, Pair};
use joint_automaton::{JointAutomaton, Limits};
use selector::SelectorLayout;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;

use std::fmt::Debug;
use std::fs;

const MAGIC: &[u8; 4] = b"K8J1";
const TAG_BYTES: usize = 16;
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

fn error(e: impl Debug) -> String {
    format!("{e:?}")
}

fn field_from_byte(value: u8) -> Result<WaveBField, String> {
    match value {
        0 => Ok(WaveBField::Triangle2),
        1 => Ok(WaveBField::Triangle7),
        2 => Ok(WaveBField::Modulated2),
        3 => Ok(WaveBField::Modulated7),
        _ => Err("unknown field".into()),
    }
}

fn index(
    recipe: RecipeId,
    field: WaveBField,
    horizon: usize,
    selected: usize,
    seeds: &[u32],
) -> Result<JointAutomaton<Pair>, String> {
    let mut sources = Vec::with_capacity(seeds.len());

    for &seed in seeds {
        let stream = Context::new(recipe, field, seed, horizon)?
            .generate()?;

        sources.push((seed, stream));
    }

    JointAutomaton::new(
        &sources,
        selected,
        Limits::default(),
    )
    .map_err(error)
}

fn flatten(pairs: &[Pair]) -> Vec<u8> {
    pairs.iter().flatten().copied().collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join("")
}

fn integrity(body: &[u8], output: &[u8]) -> [u8; TAG_BYTES] {
    let mut hasher = blake3::Hasher::new();

    hasher.update(b"K8DNZ-JOINT-PACKET-V1");
    hasher.update(body);
    hasher.update(output);

    hasher.finalize().as_bytes()[..TAG_BYTES]
        .try_into()
        .unwrap()
}

fn demo(destination: &str) -> Result<(), String> {
    let schedule: Vec<usize> =
        (8..=128).step_by(8).collect();

    let pairs = Context::new(
        RecipeId::FixedV1,
        WaveBField::Triangle2,
        0,
        HORIZON,
    )?
    .replay(&schedule)?;

    let output = flatten(&pairs);

    fs::write(destination, &output).map_err(error)?;

    println!("demo_bytes={}", output.len());

    Ok(())
}

fn encode(source: &str, destination: &str) -> Result<(), String> {
    let raw = fs::read(source).map_err(error)?;

    if raw.is_empty()
        || raw.len() % 6 != 0
        || raw.len() / 6 > HORIZON
    {
        return Err("invalid input length".into());
    }

    let target: Vec<Pair> = raw
        .chunks_exact(6)
        .map(|chunk| chunk.try_into().unwrap())
        .collect();

    let recipe = RecipeId::FixedV1;
    let field = WaveBField::Triangle2;

    let joint = index(
        recipe,
        field,
        HORIZON,
        target.len(),
        &SEEDS,
    )?;

    let capacity = joint.counts().distinct;

    let layout = SelectorLayout::new(capacity)
        .map_err(error)?;

    let rank = joint.rank(&target).map_err(error)?;
    let selector = layout.encode(rank).map_err(error)?;

    let mut packet = MAGIC.to_vec();

    packet.extend_from_slice(&[
        recipe.to_byte(),
        0,
        HORIZON as u8,
        target.len() as u8,
        SEEDS.len() as u8,
    ]);

    for seed in SEEDS {
        packet.extend_from_slice(&seed.to_be_bytes());
    }

    let header_bytes = packet.len();

    packet.extend_from_slice(&selector);

    let tag = integrity(&packet, &raw);
    packet.extend_from_slice(&tag);

    fs::write(destination, &packet).map_err(error)?;

    println!("distinct_outputs={capacity}");
    println!("rank={rank}");
    println!("selector={}", hex(&selector));
    println!("selector_bits={}", layout.bits());
    println!("selector_bytes={}", selector.len());
    println!("context_bytes={header_bytes}");
    println!("integrity_bytes={TAG_BYTES}");
    println!("source_bytes={}", raw.len());
    println!("packet_bytes={}", packet.len());
    println!("ENCODE=PASS");

    Ok(())
}

fn decode(source: &str, destination: &str) -> Result<(), String> {
    let packet = fs::read(source).map_err(error)?;

    if packet.len() < 9 + TAG_BYTES {
        return Err("truncated packet".into());
    }

    let (body, stored_tag) =
        packet.split_at(packet.len() - TAG_BYTES);

    if &body[..4] != MAGIC {
        return Err("unsupported packet format".into());
    }

    let recipe = RecipeId::from_byte(body[4])
        .ok_or("unknown recipe")?;

    let field = field_from_byte(body[5])?;

    let horizon = body[6] as usize;
    let selected = body[7] as usize;
    let seed_count = body[8] as usize;

    if horizon == 0
        || horizon > HORIZON
        || selected == 0
        || selected > horizon
        || seed_count == 0
        || seed_count > 16
    {
        return Err("invalid context dimensions".into());
    }

    let header_end = 9 + seed_count * 4;

    if body.len() < header_end {
        return Err("truncated seed list".into());
    }

    let seeds: Vec<u32> = body[9..header_end]
        .chunks_exact(4)
        .map(|chunk| {
            u32::from_be_bytes(chunk.try_into().unwrap())
        })
        .collect();

    if seeds.windows(2).any(|w| w[0] >= w[1]) {
        return Err("noncanonical seed list".into());
    }

    let joint = index(
        recipe,
        field,
        horizon,
        selected,
        &seeds,
    )?;

    let layout = SelectorLayout::new(
        joint.counts().distinct,
    )
    .map_err(error)?;

    let rank = layout
        .decode(&body[header_end..])
        .map_err(error)?;

    let decoded = joint.unrank(rank).map_err(error)?;

    let raw = flatten(&decoded.output);

    if integrity(body, &raw).as_slice() != stored_tag {
        return Err("context or integrity mismatch".into());
    }

    fs::write(destination, &raw).map_err(error)?;

    if let Some((seed, schedule)) = decoded.canonical() {
        println!("canonical_seed={seed:08X}");
        println!("schedule={schedule:?}");
    }

    println!("supporting_seeds={}", decoded.witnesses.len());
    println!("decoded_bytes={}", raw.len());
    println!("DECODE=PASS");

    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();

    let result = match args.as_slice() {
        [_, mode, output] if mode == "demo" => {
            demo(output)
        }
        [_, mode, input, output] if mode == "encode" => {
            encode(input, output)
        }
        [_, mode, input, output] if mode == "decode" => {
            decode(input, output)
        }
        _ => Err(
            "usage: demo OUT | encode IN OUT | decode IN OUT"
                .into()
        ),
    };

    if let Err(e) = result {
        eprintln!("REJECTED: {e}");
        std::process::exit(1);
    }
}
