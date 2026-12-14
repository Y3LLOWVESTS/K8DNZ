#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use context::{Context, Pair};
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;

use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;

const H: usize = 128;
const MAX_BYTES: usize = 516;
const HEADER: usize = 25;
const MAGIC: &[u8; 4] = b"K8E1";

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

type Table = Vec<Vec<u128>>;
type Streams = Vec<Vec<u8>>;

fn cadence_sources() -> Result<Vec<Vec<usize>>, String> {
    let mut streams = Vec::new();
    let mut union = BTreeSet::<Pair>::new();

    for seed in SEEDS {
        let ctx = Context::new(
            RecipeId::FixedV1,
            WaveBField::Triangle2,
            seed,
            H,
        )?;

        let stream = ctx.generate()?;

        if stream.len() != H {
            return Err("invalid source horizon".into());
        }

        union.extend(stream.iter().copied());
        streams.push(stream);
    }

    let alphabet: Vec<Pair> = union.into_iter().collect();

    println!("union_alphabet={}", alphabet.len());

    if alphabet.len() != 270 {
        return Err("unexpected source alphabet".into());
    }

    streams
        .iter()
        .map(|stream| {
            stream
                .iter()
                .map(|pair| {
                    alphabet
                        .binary_search(pair)
                        .map_err(|_| "missing pair rank".to_string())
                })
                .collect()
        })
        .collect()
}

fn mask(bits: usize) -> usize {
    (1usize << bits) - 1
}

fn project(
    sources: &[Vec<usize>],
    bits: usize,
) -> Streams {
    sources
        .iter()
        .map(|stream| {
            stream
                .iter()
                .map(|rank| (rank & mask(bits)) as u8)
                .collect()
        })
        .collect()
}

fn pascal() -> Table {
    let mut c = vec![vec![0u128; H + 1]; H + 1];

    c[0][0] = 1;

    for n in 1..=H {
        c[n][0] = 1;

        for k in 1..=n {
            c[n][k] = c[n - 1][k - 1] + c[n - 1][k];
        }
    }

    c
}

fn rank_width(
    table: &Table,
    count: usize,
) -> usize {
    let max_rank = table[H][count] - 1;

    let bits = u128::BITS - max_rank.leading_zeros();

    bits.div_ceil(8) as usize
}

fn schedule_rank(
    table: &Table,
    schedule: &[usize],
) -> u128 {
    schedule
        .iter()
        .enumerate()
        .map(|(i, &position)| table[position][i + 1])
        .sum()
}

fn schedule_unrank(
    table: &Table,
    count: usize,
    mut rank: u128,
) -> Result<Vec<usize>, String> {
    if count == 0
        || count > H
        || rank >= table[H][count]
    {
        return Err("invalid schedule rank".into());
    }

    let mut schedule = vec![0usize; count];
    let mut upper = H;

    for j in (1..=count).rev() {
        let mut p = upper - 1;

        while table[p][j] > rank {
            p -= 1;
        }

        schedule[j - 1] = p;
        rank -= table[p][j];
        upper = p;
    }

    if rank != 0 {
        return Err("nonzero unrank remainder".into());
    }

    Ok(schedule)
}

fn expand(
    raw: &[u8],
    bits: usize,
) -> Vec<u8> {
    let mut symbols =
        Vec::with_capacity(raw.len() * (8 / bits));

    for &byte in raw {
        for shift in (0..8).step_by(bits).rev() {
            symbols.push(
                (byte >> shift) & mask(bits) as u8
            );
        }
    }

    symbols
}

fn pack(
    symbols: &[u8],
    bits: usize,
) -> Vec<u8> {
    symbols
        .chunks_exact(8 / bits)
        .map(|chunk| {
            chunk.iter().fold(
                0u16,
                |acc, &symbol| {
                    (acc << bits) | symbol as u16
                },
            ) as u8
        })
        .collect()
}

fn greedy(
    source: &[u8],
    target: &[u8],
) -> Vec<usize> {
    let mut schedule = Vec::new();

    for (position, &symbol) in source.iter().enumerate() {
        if schedule.len() == target.len() {
            break;
        }

        if symbol == target[schedule.len()] {
            schedule.push(position);
        }
    }

    schedule
}

fn encode(
    raw: &[u8],
    bits: usize,
    sources: &Streams,
    table: &Table,
) -> Result<(Vec<u8>, usize), String> {
    if raw.is_empty() || raw.len() > MAX_BYTES {
        return Err("unsupported source size".into());
    }

    let symbols = expand(raw, bits);
    let mut packet = Vec::new();

    packet.extend_from_slice(MAGIC);
    packet.push(bits as u8);
    packet.extend_from_slice(
        &(raw.len() as u32).to_le_bytes()
    );
    packet.extend_from_slice(
        &blake3::hash(raw).as_bytes()[..16]
    );

    let mut cursor = 0usize;
    let mut blocks = 0usize;

    while cursor < symbols.len() {
        let mut best_seed = 0usize;
        let mut best_schedule = Vec::new();

        for (seed, source) in sources.iter().enumerate() {
            let schedule = greedy(
                source,
                &symbols[cursor..],
            );

            if schedule.len() > best_schedule.len() {
                best_seed = seed;
                best_schedule = schedule;
            }
        }

        let count = best_schedule.len();

        if count == 0 {
            return Err("symbol is unreachable".into());
        }

        let rank = schedule_rank(
            table,
            &best_schedule,
        );

        let width = rank_width(table, count);

        packet.push(best_seed as u8);
        packet.push(count as u8);

        packet.extend_from_slice(
            &rank.to_le_bytes()[..width]
        );

        cursor += count;
        blocks += 1;
    }

    Ok((packet, blocks))
}

fn decode(
    packet: &[u8],
    ranks: &[Vec<usize>],
    table: &Table,
) -> Result<Vec<u8>, String> {
    if packet.len() < HEADER
        || &packet[..4] != MAGIC
    {
        return Err("invalid packet header".into());
    }

    let bits = packet[4] as usize;

    if !matches!(bits, 1 | 2 | 4 | 8) {
        return Err("invalid symbol width".into());
    }

    let length = u32::from_le_bytes(
        packet[5..9].try_into().unwrap()
    ) as usize;

    if length == 0 || length > MAX_BYTES {
        return Err("invalid output length".into());
    }

    let total_symbols = length * (8 / bits);
    let sources = project(ranks, bits);
    let mut symbols = Vec::with_capacity(total_symbols);
    let mut cursor = HEADER;

    while symbols.len() < total_symbols {
        let block = packet
            .get(cursor..cursor + 2)
            .ok_or("truncated block header")?;

        let seed = block[0] as usize;
        let count = block[1] as usize;

        cursor += 2;

        if seed >= sources.len()
            || count == 0
            || count > H
            || count > total_symbols - symbols.len()
        {
            return Err("invalid block metadata".into());
        }

        let width = rank_width(table, count);

        let stored = packet
            .get(cursor..cursor + width)
            .ok_or("truncated schedule rank")?;

        let mut rank_bytes = [0u8; 16];
        rank_bytes[..width].copy_from_slice(stored);

        let rank = u128::from_le_bytes(rank_bytes);

        cursor += width;

        let schedule = schedule_unrank(
            table,
            count,
            rank,
        )?;

        for position in schedule {
            symbols.push(sources[seed][position]);
        }
    }

    if cursor != packet.len() {
        return Err("unexpected trailing bytes".into());
    }

    let raw = pack(&symbols, bits);

    if raw.len() != length {
        return Err("decoded length mismatch".into());
    }

    if &blake3::hash(&raw).as_bytes()[..16]
        != &packet[9..25]
    {
        return Err("integrity digest mismatch".into());
    }

    Ok(raw)
}

fn digest_control() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(96);

    for counter in 0u32..3 {
        let mut hasher = blake3::Hasher::new();

        hasher.update(
            b"K8DNZ-M8.4A-INDEPENDENT-CONTROL"
        );

        hasher.update(&counter.to_be_bytes());

        bytes.extend_from_slice(
            hasher.finalize().as_bytes()
        );
    }

    bytes
}

fn run() -> Result<(), String> {
    println!("MILESTONE=M8.4b");

    let filename = std::env::args_os()
        .nth(1)
        .unwrap_or_else(|| "text/Genesis1.txt".into());

    let file = File::open(&filename)
        .map_err(|e| e.to_string())?;

    let mut external = Vec::new();

    file.take(MAX_BYTES as u64)
        .read_to_end(&mut external)
        .map_err(|e| e.to_string())?;

    if external.len() != MAX_BYTES {
        return Err("external sample requires 516 bytes".into());
    }

    let ranks = cadence_sources()?;
    let table = pascal();

    let zeros = vec![0u8; 96];
    let digest = digest_control();

    let cases: [(&str, &[u8]); 4] = [
        ("genesis_96", &external[..96]),
        ("genesis_516", &external),
        ("zeros_96", &zeros),
        ("digest_96", &digest),
    ];

    let mut negative_checked = false;

    for bits in [1usize, 2, 4, 8] {
        let sources = project(&ranks, bits);

        for (label, raw) in cases {
            let (packet, blocks) = encode(
                raw,
                bits,
                &sources,
                &table,
            )?;

            let rebuilt = decode(
                &packet,
                &ranks,
                &table,
            )?;

            if rebuilt.as_slice() != raw {
                return Err(format!(
                    "{label}: exact replay failed"
                ));
            }

            let payload_bytes = packet.len() - HEADER;

            let seed_count_bytes = blocks * 2;

            let rank_bytes =
                payload_bytes - seed_count_bytes;

            let difference =
                raw.len() as i64 - packet.len() as i64;

            println!(
                "case={label} mode={bits} \
                 original={} packet={} \
                 blocks={blocks} header={HEADER} \
                 seed_count_bytes={seed_count_bytes} \
                 rank_bytes={rank_bytes} \
                 saved_bytes={difference} \
                 exact=true",
                raw.len(),
                packet.len(),
            );

            if !negative_checked {
                let mut damaged = packet.clone();
                damaged[9] ^= 1;

                match decode(&damaged, &ranks, &table) {
                    Err(e)
                        if e == "integrity digest mismatch" => {}
                    _ => {
                        return Err(
                            "negative control failed".into()
                        );
                    }
                }

                negative_checked = true;
            }
        }
    }

    println!("EXTERNAL_ROUNDTRIPS=PASS");
    println!("INTEGRITY_CONTROL=PASS");
    println!("M8.4b_PROBE=PASS");

    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("M8.4b_PROBE=FAIL: {e}");
        std::process::exit(1);
    }
}
