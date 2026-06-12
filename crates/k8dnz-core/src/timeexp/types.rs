use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PluralityMode {
    OneBit,
    TwoBit,
    FourBit,
    EightBit,
}

impl PluralityMode {
    pub const fn bits_per_symbol(self) -> u8 {
        match self {
            Self::OneBit => 1,
            Self::TwoBit => 2,
            Self::FourBit => 4,
            Self::EightBit => 8,
        }
    }

    pub const fn alphabet_size(self) -> u16 {
        1u16 << self.bits_per_symbol()
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::OneBit => "mode1",
            Self::TwoBit => "mode2",
            Self::FourBit => "mode4",
            Self::EightBit => "mode8",
        }
    }

    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "1" | "mode1" => Some(Self::OneBit),
            "2" | "mode2" => Some(Self::TwoBit),
            "4" | "mode4" => Some(Self::FourBit),
            "8" | "mode8" => Some(Self::EightBit),
            _ => None,
        }
    }

    pub const fn bytes_from_symbol_count(self, symbol_count: usize) -> usize {
        let bits = symbol_count.saturating_mul(self.bits_per_symbol() as usize);
        (bits + 7) / 8
    }
}

impl fmt::Display for PluralityMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimitiveSeed {
    pub bytes: Vec<u8>,
}

impl PrimitiveSeed {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }

    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn is_within_first_pass_budget(&self) -> bool {
        self.byte_len() <= 40
    }

    pub fn to_hex(&self) -> String {
        self.bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    pub fn from_hex(hex: &str) -> Result<Self, String> {
        let trimmed = hex.trim();
        if trimmed.is_empty() {
            return Ok(Self::new(Vec::new()));
        }
        if trimmed.len() % 2 != 0 {
            return Err("seed hex must have even length".to_string());
        }

        let mut bytes = Vec::with_capacity(trimmed.len() / 2);
        let raw = trimmed.as_bytes();
        let mut i = 0usize;
        while i < raw.len() {
            let hi = decode_hex_nibble(raw[i]).ok_or_else(|| {
                format!("invalid hex digit '{}' at offset {}", raw[i] as char, i)
            })?;
            let lo = decode_hex_nibble(raw[i + 1]).ok_or_else(|| {
                format!("invalid hex digit '{}' at offset {}", raw[i + 1] as char, i + 1)
            })?;
            bytes.push((hi << 4) | lo);
            i += 2;
        }

        Ok(Self::new(bytes))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimitiveRecipe {
    pub recipe_id: String,
    pub seed: PrimitiveSeed,
    pub v_a: u32,
    pub v_c: u32,
    pub epsilon: u32,
    pub v_l: u32,
    pub delta_turns_q32: u32,
    pub phase_bias: u32,
    pub field_seed: u32,
    pub quant_bias: u32,
    pub null_symbol: Option<u16>,
}

impl PrimitiveRecipe {
    pub fn stub() -> Self {
        Self {
            recipe_id: "timeexp.stub.v1".to_string(),
            seed: PrimitiveSeed::new(vec![0x13, 0x37, 0xCA, 0xDE, 0x01, 0x02, 0x03, 0x04]),
            v_a: 997,
            v_c: 1009,
            epsilon: 17,
            v_l: 256,
            delta_turns_q32: 0x8000_0000,
            phase_bias: 0x1357_9BDF,
            field_seed: 0x2468_ACED,
            quant_bias: 0,
            null_symbol: None,
        }
    }

    pub fn law_byte_len_estimate(&self) -> usize {
        let fixed_u32_fields = 8 * std::mem::size_of::<u32>();
        let null_bytes = 1 + if self.null_symbol.is_some() { 2 } else { 0 };
        4 + self.recipe_id.len() + self.seed.byte_len() + fixed_u32_fields + null_bytes
    }

    pub fn seed_hex(&self) -> String {
        self.seed.to_hex()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScheduleEncoding {
    AbsoluteU64,
    DeltaU64,
    DeltaVarintEstimate,
    DeltaOfDeltaEstimate,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FitConfig {
    pub max_ticks: u64,
    pub encoding: ScheduleEncoding,
}

impl Default for FitConfig {
    fn default() -> Self {
        Self {
            max_ticks: 1_000_000,
            encoding: ScheduleEncoding::DeltaVarintEstimate,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SrtmEntry {
    pub symbol_index: usize,
    pub symbol: u16,
    pub tick: u64,
    pub delta: u64,
}

impl SrtmEntry {
    pub const fn is_first(self) -> bool {
        self.symbol_index == 0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct CoverageStats {
    pub distinct_symbols_seen: usize,
    pub alphabet_size: usize,
    pub coverage_ppm: u64,
    pub first_occurrence_tick: Vec<Option<u64>>,
}

impl CoverageStats {
    pub fn fully_covered(&self) -> bool {
        self.alphabet_size != 0 && self.distinct_symbols_seen == self.alphabet_size
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct SrtmSummary {
    pub symbol_count: usize,
    pub first_tick: Option<u64>,
    pub last_tick: Option<u64>,
    pub max_delta: u64,
    pub median_delta: u64,
    pub mean_delta_floor: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RunReport {
    pub recipe_id: String,
    pub mode: String,
    pub input_bytes: usize,
    pub symbol_count: usize,
    pub max_ticks: u64,
    pub exact_replay: bool,
    pub first_mismatch_index: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RunArtifacts {
    pub target_symbols: Vec<u16>,
    pub replayed_symbols: Vec<u16>,
    pub entries: Vec<SrtmEntry>,
    pub report: RunReport,
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}