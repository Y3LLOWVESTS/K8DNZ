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
const MAGIC: &[u8; 4] = b"K8P1";

const TOP: u64 = 0xffff_ffff;
const HALF: u64 = 0x8000_0000;
const QUARTER: u64 = 0x4000_0000;
const THREE_QUARTERS: u64 = 0xc000_0000;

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

type Sources = Vec<Vec<usize>>;
type Prior = Vec<Vec<u64>>;

fn cadence_sources() -> Result<Sources, String> {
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

    streams.iter().map(|stream| {
        stream.iter().map(|pair| {
            alphabet.binary_search(pair)
                .map_err(|_| "missing rank".to_string())
        }).collect()
    }).collect()
}

#[derive(Clone, Copy)]
enum Kind {
    Plain = 0,
    Cadence = 1,
    Scrambled = 2,
}

impl Kind {
    fn parse(value: u8) -> Result<Self, String> {
        match value {
            0 => Ok(Self::Plain),
            1 => Ok(Self::Cadence),
            2 => Ok(Self::Scrambled),
            _ => Err("invalid model identifier".into()),
        }
    }
}

fn build_prior(
    sources: &Sources,
    bits: usize,
    kind: Kind,
) -> Prior {
    let a = 1usize << bits;
    let mask = a - 1;
    let mass = a.max(16) as u64;

    if matches!(kind, Kind::Plain) {
        return vec![
            vec![mass / a as u64; a];
            a + 1
        ];
    }

    let mut counts =
        vec![vec![0u64; a]; a + 1];

    for stream in sources {
        let symbols: Vec<usize> = (0..H)
            .map(|i| {
                let position = match kind {
                    Kind::Scrambled =>
                        (37 * i + 11) % H,
                    _ => i,
                };

                stream[position] & mask
            })
            .collect();

        for &symbol in &symbols {
            counts[a][symbol] += 1;
        }

        for pair in symbols.windows(2) {
            counts[pair[0]][pair[1]] += 1;
        }
    }

    counts.iter().map(|row| {
        let total: u64 = row.iter().sum();

        if total == 0 {
            return vec![mass / a as u64; a];
        }

        let mut cumulative = 0u64;
        let mut previous = 0u64;

        row.iter().map(|&count| {
            cumulative += count;

            let scaled = mass * cumulative / total;
            let weight = scaled - previous;

            previous = scaled;
            weight
        }).collect()
    }).collect()
}

struct Model {
    a: usize,
    previous: usize,
    prior: Prior,
    global: Vec<u64>,
    global_total: u64,
    local: Vec<Vec<u64>>,
}

impl Model {
    fn new(bits: usize, prior: Prior) -> Self {
        let a = 1usize << bits;

        Self {
            a,
            previous: a,
            prior,
            global: vec![1; a],
            global_total: a as u64,
            local: vec![vec![0; a]; a + 1],
        }
    }

    fn cumulative(&self) -> Vec<u64> {
        let mut out =
            Vec::with_capacity(self.a + 1);

        out.push(0);

        for s in 0..self.a {
            let frequency =
                1
                + self.prior[self.previous][s]
                + 4 * self.local[self.previous][s]
                + 32 * self.global[s]
                    / self.global_total;

            out.push(out[s] + frequency);
        }

        out
    }

    fn observe(&mut self, symbol: usize) {
        self.local[self.previous][symbol] += 1;
        self.global[symbol] += 1;
        self.global_total += 1;
        self.previous = symbol;
    }
}

#[derive(Default)]
struct BitWriter {
    bytes: Vec<u8>,
    used: usize,
}

impl BitWriter {
    fn put(&mut self, bit: u8) {
        if self.used == 0 {
            self.bytes.push(0);
        }

        let last = self.bytes.len() - 1;

        self.bytes[last] |= bit << (7 - self.used);
        self.used = (self.used + 1) % 8;
    }
}

struct BitReader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> BitReader<'a> {
    fn get(&mut self) -> u64 {
        let byte = self.bytes
            .get(self.position / 8)
            .copied()
            .unwrap_or(0);

        let shift = 7 - self.position % 8;
        self.position += 1;

        ((byte >> shift) & 1) as u64
    }
}

struct Encoder {
    low: u64,
    high: u64,
    pending: usize,
    writer: BitWriter,
}

impl Encoder {
    fn new() -> Self {
        Self {
            low: 0,
            high: TOP,
            pending: 0,
            writer: BitWriter::default(),
        }
    }

    fn emit(&mut self, bit: u8) {
        self.writer.put(bit);

        for _ in 0..self.pending {
            self.writer.put(bit ^ 1);
        }

        self.pending = 0;
    }

    fn symbol(
        &mut self,
        lower: u64,
        upper: u64,
        total: u64,
    ) {
        let range = self.high - self.low + 1;

        self.high =
            self.low + range * upper / total - 1;

        self.low += range * lower / total;

        loop {
            if self.high < HALF {
                self.emit(0);
            } else if self.low >= HALF {
                self.emit(1);
                self.low -= HALF;
                self.high -= HALF;
            } else if self.low >= QUARTER
                && self.high < THREE_QUARTERS
            {
                self.pending += 1;
                self.low -= QUARTER;
                self.high -= QUARTER;
            } else {
                break;
            }

            self.low *= 2;
            self.high = self.high * 2 + 1;
        }
    }

    fn finish(mut self) -> Vec<u8> {
        self.pending += 1;

        if self.low < QUARTER {
            self.emit(0);
        } else {
            self.emit(1);
        }

        self.writer.bytes
    }
}

struct Decoder<'a> {
    low: u64,
    high: u64,
    value: u64,
    reader: BitReader<'a>,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        let mut reader = BitReader {
            bytes,
            position: 0,
        };

        let mut value = 0u64;

        for _ in 0..32 {
            value = value * 2 + reader.get();
        }

        Self {
            low: 0,
            high: TOP,
            value,
            reader,
        }
    }

    fn symbol(&mut self, cumulative: &[u64]) -> usize {
        let total = *cumulative.last().unwrap();
        let range = self.high - self.low + 1;

        let scaled =
            ((self.value - self.low + 1)
                * total - 1) / range;

        let symbol = cumulative
            .partition_point(|&v| v <= scaled) - 1;

        self.high = self.low
            + range * cumulative[symbol + 1]
                / total - 1;

        self.low +=
            range * cumulative[symbol] / total;

        loop {
            if self.high < HALF {
            } else if self.low >= HALF {
                self.low -= HALF;
                self.high -= HALF;
                self.value -= HALF;
            } else if self.low >= QUARTER
                && self.high < THREE_QUARTERS
            {
                self.low -= QUARTER;
                self.high -= QUARTER;
                self.value -= QUARTER;
            } else {
                break;
            }

            self.low *= 2;
            self.high = self.high * 2 + 1;
            self.value =
                self.value * 2 + self.reader.get();
        }

        symbol
    }
}

fn encode_body(
    raw: &[u8],
    bits: usize,
    prior: Prior,
) -> Vec<u8> {
    let mut model = Model::new(bits, prior);
    let mut coder = Encoder::new();

    let mask = (1usize << bits) - 1;

    for &byte in raw {
        for shift in (0..8).step_by(bits).rev() {
            let symbol =
                ((byte as usize) >> shift) & mask;

            let cumulative = model.cumulative();

            coder.symbol(
                cumulative[symbol],
                cumulative[symbol + 1],
                *cumulative.last().unwrap(),
            );

            model.observe(symbol);
        }
    }

    coder.finish()
}

fn encode(
    raw: &[u8],
    bits: usize,
    kind: Kind,
    sources: &Sources,
) -> Vec<u8> {
    let prior = build_prior(sources, bits, kind);
    let body = encode_body(raw, bits, prior);

    let mut packet = Vec::new();

    packet.extend_from_slice(MAGIC);
    packet.push((kind as u8) << 4 | bits as u8);

    packet.extend_from_slice(
        &(raw.len() as u32).to_le_bytes()
    );

    packet.extend_from_slice(
        &blake3::hash(raw).as_bytes()[..16]
    );

    packet.extend_from_slice(&body);

    packet
}

fn decode(
    packet: &[u8],
    sources: &Sources,
) -> Result<Vec<u8>, String> {
    if packet.len() <= HEADER
        || &packet[..4] != MAGIC
    {
        return Err("invalid packet header".into());
    }

    let bits = (packet[4] & 15) as usize;
    let kind = Kind::parse(packet[4] >> 4)?;

    if !matches!(bits, 1 | 2 | 4 | 8) {
        return Err("invalid plurality".into());
    }

    let length = u32::from_le_bytes(
        packet[5..9].try_into().unwrap()
    ) as usize;

    if length == 0 || length > MAX_BYTES {
        return Err("invalid output length".into());
    }

    let prior = build_prior(sources, bits, kind);

    let mut model = Model::new(
        bits,
        prior.clone(),
    );

    let mut coder =
        Decoder::new(&packet[HEADER..]);

    let mut raw = Vec::with_capacity(length);

    for _ in 0..length {
        let mut byte = 0u16;

        for _ in 0..8 / bits {
            let cumulative = model.cumulative();

            let symbol = coder.symbol(&cumulative);

            model.observe(symbol);

            byte = (byte << bits) | symbol as u16;
        }

        raw.push(byte as u8);
    }

    if &blake3::hash(&raw).as_bytes()[..16]
        != &packet[9..25]
    {
        return Err("integrity mismatch".into());
    }

    let canonical =
        encode_body(&raw, bits, prior);

    if canonical.as_slice() != &packet[HEADER..] {
        return Err("noncanonical payload".into());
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
    println!("MILESTONE=M8.4d");

    let filename = std::env::args_os()
        .nth(1)
        .unwrap_or_else(|| "text/Genesis1.txt".into());

    let file = File::open(&filename)
        .map_err(|e| e.to_string())?;

    let mut external = Vec::new();

    file.take(1032)
        .read_to_end(&mut external)
        .map_err(|e| e.to_string())?;

    if external.len() < MAX_BYTES {
        return Err("external sample requires 516 bytes".into());
    }

    println!(
        "external_516_blake3={}",
        blake3::hash(&external[..516]).to_hex()
    );

    let sources = cadence_sources()?;
    let zeros = vec![0u8; 96];
    let digest = digest_control();

    let mut cases: Vec<(&str, &[u8])> = vec![
        ("genesis_96", &external[..96]),
        ("genesis_516", &external[..516]),
        ("zeros_96", &zeros),
        ("digest_96", &digest),
    ];

    if external.len() >= 1032 {
        cases.push((
            "genesis_holdout_516",
            &external[516..1032],
        ));

        println!(
            "holdout_blake3={}",
            blake3::hash(&external[516..1032])
                .to_hex()
        );
    }

    let mut roundtrips = 0usize;
    let mut negative_checked = false;
    let mut cadence_wins = 0usize;
    let mut cadence_losses = 0usize;
    let mut cadence_ties = 0usize;
    let mut temporal_wins = 0usize;
    let mut temporal_losses = 0usize;
    let mut temporal_ties = 0usize;

    for bits in [1usize, 2, 4, 8] {
        for &(label, raw) in &cases {
            let mut sizes = [0usize; 3];

            for kind in [
                Kind::Plain,
                Kind::Cadence,
                Kind::Scrambled,
            ] {
                let packet = encode(
                    raw,
                    bits,
                    kind,
                    &sources,
                );

                let rebuilt = decode(
                    &packet,
                    &sources,
                )?;

                if rebuilt.as_slice() != raw {
                    return Err(format!(
                        "{label}: exact replay failed"
                    ));
                }

                roundtrips += 1;

                sizes[kind as usize] = packet.len();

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

            let plain = sizes[0];
            let cadence = sizes[1];
            let scrambled = sizes[2];

            match cadence.cmp(&plain) {
                std::cmp::Ordering::Less =>
                    cadence_wins += 1,
                std::cmp::Ordering::Greater =>
                    cadence_losses += 1,
                std::cmp::Ordering::Equal =>
                    cadence_ties += 1,
            }

            match cadence.cmp(&scrambled) {
                std::cmp::Ordering::Less =>
                    temporal_wins += 1,
                std::cmp::Ordering::Greater =>
                    temporal_losses += 1,
                std::cmp::Ordering::Equal =>
                    temporal_ties += 1,
            }

            println!(
                "case={label} mode={bits} \
                 original={} plain={plain} \
                 cadence={cadence} \
                 scrambled={scrambled} \
                 cadence_saved={} \
                 cadence_advantage={} \
                 temporal_advantage={} exact=true",
                raw.len(),
                raw.len() as i64 - cadence as i64,
                plain as i64 - cadence as i64,
                scrambled as i64 - cadence as i64,
            );
        }
    }

    println!("roundtrips={roundtrips}");

    println!(
        "cadence_vs_plain \
         wins={cadence_wins} \
         losses={cadence_losses} \
         ties={cadence_ties}"
    );

    println!(
        "cadence_vs_scrambled \
         wins={temporal_wins} \
         losses={temporal_losses} \
         ties={temporal_ties}"
    );

    println!("EXTERNAL_ROUNDTRIPS=PASS");
    println!("INTEGRITY_CONTROL=PASS");
    println!("M8.4d_PROBE=PASS");

    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("M8.4d_PROBE=FAIL: {e}");
        std::process::exit(1);
    }
}
