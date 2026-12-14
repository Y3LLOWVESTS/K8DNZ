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
const MAGIC: &[u8; 4] = b"K8E2";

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

struct Model {
    n: usize,
    next: Vec<[usize; 256]>,
    ways: Vec<Vec<u128>>,
}

impl Model {
    fn new(stream: &[u8]) -> Self {
        let n = stream.len();

        assert!(n <= H);

        let mut next = vec![[n; 256]; n + 1];
        let mut ways = vec![vec![0u128; n + 1]; n + 1];

        ways[n][0] = 1;

        for p in (0..n).rev() {
            next[p] = next[p + 1];
            next[p][stream[p] as usize] = p;

            ways[p][0] = 1;

            let duplicate =
                next[p + 1][stream[p] as usize];

            for k in 1..=n - p {
                let added = ways[p + 1][k - 1];

                let removed = if duplicate < n {
                    ways[duplicate + 1][k - 1]
                } else {
                    0
                };

                ways[p][k] =
                    ways[p + 1][k] + (added - removed);
            }
        }

        Self { n, next, ways }
    }

    fn count(&self, k: usize) -> u128 {
        self.ways[0][k]
    }

    fn rank(&self, target: &[u8]) -> Result<u128, String> {
        if target.len() > self.n {
            return Err("target too long".into());
        }

        let mut rank = 0u128;
        let mut p = 0usize;

        for (i, &symbol) in target.iter().enumerate() {
            let remaining = target.len() - i - 1;

            for smaller in 0..symbol as usize {
                let q = self.next[p][smaller];

                if q < self.n {
                    rank += self.ways[q + 1][remaining];
                }
            }

            let q = self.next[p][symbol as usize];

            if q == self.n {
                return Err("unreachable output".into());
            }

            p = q + 1;
        }

        if rank >= self.count(target.len()) {
            return Err("rank out of bounds".into());
        }

        Ok(rank)
    }

    fn unrank(
        &self,
        k: usize,
        mut rank: u128,
    ) -> Result<Vec<u8>, String> {
        if k == 0 || k > self.n || rank >= self.count(k) {
            return Err("invalid distinct-output rank".into());
        }

        let mut p = 0usize;
        let mut out = Vec::with_capacity(k);

        for remaining in (0..k).rev() {
            let mut selected = None;

            for symbol in 0..256usize {
                let q = self.next[p][symbol];

                if q == self.n {
                    continue;
                }

                let count = self.ways[q + 1][remaining];

                if rank < count {
                    selected = Some((symbol as u8, q));
                    break;
                }

                rank -= count;
            }

            let (symbol, q) = selected
                .ok_or("distinct-output unrank failed")?;

            out.push(symbol);
            p = q + 1;
        }

        if rank != 0 {
            return Err("nonzero rank remainder".into());
        }

        Ok(out)
    }
}

fn width(count: u128) -> usize {
    assert!(count > 0);

    let bits = u128::BITS
        - (count - 1).leading_zeros();

    bits.div_ceil(8) as usize
}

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
            return Err("unexpected horizon".into());
        }

        union.extend(stream.iter().copied());
        streams.push(stream);
    }

    let alphabet: Vec<Pair> =
        union.into_iter().collect();

    if alphabet.len() != 270 {
        return Err("unexpected alphabet".into());
    }

    println!("union_alphabet={}", alphabet.len());

    streams
        .iter()
        .map(|stream| {
            stream.iter().map(|pair| {
                alphabet.binary_search(pair)
                    .map_err(|_| "missing rank".to_string())
            }).collect()
        })
        .collect()
}

fn models(
    sources: &[Vec<usize>],
    bits: usize,
) -> Vec<Model> {
    let mask = (1usize << bits) - 1;

    sources.iter().map(|stream| {
        let projected: Vec<u8> = stream
            .iter()
            .map(|rank| (rank & mask) as u8)
            .collect();

        Model::new(&projected)
    }).collect()
}

fn expand(raw: &[u8], bits: usize) -> Vec<u8> {
    let mask = ((1usize << bits) - 1) as u8;

    let mut out =
        Vec::with_capacity(raw.len() * (8 / bits));

    for &byte in raw {
        for shift in (0..8).step_by(bits).rev() {
            out.push((byte >> shift) & mask);
        }
    }

    out
}

fn pack(symbols: &[u8], bits: usize) -> Vec<u8> {
    symbols
        .chunks_exact(8 / bits)
        .map(|chunk| {
            chunk.iter().fold(0u16, |acc, &symbol| {
                (acc << bits) | symbol as u16
            }) as u8
        })
        .collect()
}

fn schedule_widths() -> Vec<usize> {
    let mut c = vec![vec![0u128; H + 1]; H + 1];

    c[0][0] = 1;

    for n in 1..=H {
        c[n][0] = 1;

        for k in 1..=n {
            c[n][k] =
                c[n - 1][k - 1] + c[n - 1][k];
        }
    }

    (0..=H)
        .map(|k| width(c[H][k]))
        .collect()
}

#[derive(Clone, Copy)]
struct Block {
    seed: usize,
    count: usize,
}

struct Plan {
    bytes: usize,
    blocks: Vec<Block>,
}

fn optimal_plan(
    target: &[u8],
    models: &[Model],
    widths: &[Vec<usize>],
) -> Result<Plan, String> {
    let n = target.len();

    let mut costs = vec![usize::MAX; n + 1];
    let mut choices = vec![None::<Block>; n];

    costs[n] = 0;

    for i in (0..n).rev() {
        for (seed, model) in models.iter().enumerate() {
            let mut p = 0usize;

            for end in i..n {
                let q = model.next[p][target[end] as usize];

                if q == model.n {
                    break;
                }

                p = q + 1;

                let count = end - i + 1;

                if costs[end + 1] == usize::MAX {
                    continue;
                }

                let candidate =
                    2 + widths[seed][count]
                    + costs[end + 1];

                if candidate < costs[i] {
                    costs[i] = candidate;

                    choices[i] = Some(Block {
                        seed,
                        count,
                    });
                }
            }
        }
    }

    if costs[0] == usize::MAX {
        return Err("no complete representation".into());
    }

    let mut blocks = Vec::new();
    let mut cursor = 0usize;

    while cursor < n {
        let block = choices[cursor]
            .ok_or("missing block choice")?;

        blocks.push(block);
        cursor += block.count;
    }

    Ok(Plan {
        bytes: HEADER + costs[0],
        blocks,
    })
}

fn encode(
    raw: &[u8],
    bits: usize,
    models: &[Model],
    plan: &Plan,
) -> Result<Vec<u8>, String> {
    if raw.is_empty() || raw.len() > MAX_BYTES {
        return Err("invalid source length".into());
    }

    let target = expand(raw, bits);
    let mut packet = Vec::with_capacity(plan.bytes);

    packet.extend_from_slice(MAGIC);
    packet.push(bits as u8);

    packet.extend_from_slice(
        &(raw.len() as u32).to_le_bytes()
    );

    packet.extend_from_slice(
        &blake3::hash(raw).as_bytes()[..16]
    );

    let mut cursor = 0usize;

    for block in &plan.blocks {
        let end = cursor + block.count;
        let model = &models[block.seed];

        let rank = model.rank(&target[cursor..end])?;
        let bytes = width(model.count(block.count));

        packet.push(block.seed as u8);
        packet.push(block.count as u8);

        packet.extend_from_slice(
            &rank.to_le_bytes()[..bytes]
        );

        cursor = end;
    }

    if cursor != target.len() || packet.len() != plan.bytes {
        return Err("packet accounting mismatch".into());
    }

    Ok(packet)
}

fn decode(
    packet: &[u8],
    sources: &[Vec<usize>],
) -> Result<Vec<u8>, String> {
    if packet.len() < HEADER || &packet[..4] != MAGIC {
        return Err("invalid packet header".into());
    }

    let bits = packet[4] as usize;

    if !matches!(bits, 1 | 2 | 4 | 8) {
        return Err("invalid plurality".into());
    }

    let length = u32::from_le_bytes(
        packet[5..9].try_into().unwrap()
    ) as usize;

    if length == 0 || length > MAX_BYTES {
        return Err("invalid output length".into());
    }

    let total = length * (8 / bits);

    let models = models(sources, bits);

    let mut symbols = Vec::with_capacity(total);
    let mut cursor = HEADER;

    while symbols.len() < total {
        let metadata = packet
            .get(cursor..cursor + 2)
            .ok_or("truncated metadata")?;

        let seed = metadata[0] as usize;
        let count = metadata[1] as usize;

        cursor += 2;

        if seed >= models.len()
            || count == 0
            || count > H
            || count > total - symbols.len()
        {
            return Err("invalid block".into());
        }

        let model = &models[seed];
        let bytes = width(model.count(count));

        let stored = packet
            .get(cursor..cursor + bytes)
            .ok_or("truncated rank")?;

        let mut rank_bytes = [0u8; 16];

        rank_bytes[..bytes].copy_from_slice(stored);

        let rank = u128::from_le_bytes(rank_bytes);

        cursor += bytes;

        symbols.extend(model.unrank(count, rank)?);
    }

    if cursor != packet.len() {
        return Err("trailing packet bytes".into());
    }

    let raw = pack(&symbols, bits);

    if raw.len() != length {
        return Err("decoded length mismatch".into());
    }

    if &blake3::hash(&raw).as_bytes()[..16]
        != &packet[9..25]
    {
        return Err("integrity mismatch".into());
    }

    Ok(raw)
}

fn mathematical_control() -> Result<(), String> {
    let model = Model::new(&[0, 1, 0]);

    if model.count(0) != 1
        || model.count(1) != 2
        || model.count(2) != 3
        || model.count(3) != 1
    {
        return Err("distinct count control failed".into());
    }

    for (rank, expected) in [
        [0u8, 0],
        [0u8, 1],
        [1u8, 0],
    ].iter().enumerate() {
        if model.rank(expected)? != rank as u128
            || model.unrank(2, rank as u128)?.as_slice()
                != expected.as_slice()
        {
            return Err("rank control failed".into());
        }
    }

    if model.unrank(2, 3).is_ok() {
        return Err("invalid rank accepted".into());
    }

    Ok(())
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
    println!("MILESTONE=M8.4c");

    mathematical_control()?;
    println!("MATHEMATICAL_CONTROL=PASS");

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

    println!(
        "external_516_blake3={}",
        blake3::hash(&external).to_hex()
    );

    let sources = cadence_sources()?;
    let schedule = schedule_widths();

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
        let models = models(&sources, bits);

        let distinct_widths: Vec<Vec<usize>> =
            models.iter().map(|model| {
                (0..=H)
                    .map(|k| width(model.count(k)))
                    .collect()
            }).collect();

        let schedule_widths =
            vec![schedule.clone(); models.len()];

        for (label, raw) in cases {
            let symbols = expand(raw, bits);

            let schedule_plan = optimal_plan(
                &symbols,
                &models,
                &schedule_widths,
            )?;

            let distinct_plan = optimal_plan(
                &symbols,
                &models,
                &distinct_widths,
            )?;

            let packet = encode(
                raw,
                bits,
                &models,
                &distinct_plan,
            )?;

            if packet.len() > schedule_plan.bytes {
                return Err(
                    "distinct representation regressed".into()
                );
            }

            let rebuilt = decode(&packet, &sources)?;

            if rebuilt.as_slice() != raw {
                return Err("external replay failed".into());
            }

            let metadata_bytes =
                distinct_plan.blocks.len() * 2;

            let rank_bytes =
                packet.len() - HEADER - metadata_bytes;

            println!(
                "case={label} mode={bits} \
                 original={} \
                 optimal_schedule_budget={} \
                 distinct_packet={} \
                 blocks={} \
                 header={HEADER} \
                 metadata_bytes={metadata_bytes} \
                 rank_bytes={rank_bytes} \
                 rank_advantage={} \
                 saved_bytes={} exact=true",
                raw.len(),
                schedule_plan.bytes,
                packet.len(),
                distinct_plan.blocks.len(),
                schedule_plan.bytes - packet.len(),
                raw.len() as i64 - packet.len() as i64,
            );

            if !negative_checked {
                let mut damaged = packet.clone();
                damaged[9] ^= 1;

                match decode(&damaged, &sources) {
                    Err(e) if e == "integrity mismatch" => {}
                    _ => return Err(
                        "integrity control failed".into()
                    ),
                }

                negative_checked = true;
            }
        }
    }

    println!("EXTERNAL_ROUNDTRIPS=PASS");
    println!("INTEGRITY_CONTROL=PASS");
    println!("M8.4c_PROBE=PASS");

    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("M8.4c_PROBE=FAIL: {e}");
        std::process::exit(1);
    }
}
