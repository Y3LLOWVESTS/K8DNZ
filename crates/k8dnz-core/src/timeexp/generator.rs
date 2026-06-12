use crate::timeexp::types::{CoverageStats, PluralityMode, PrimitiveRecipe};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GeneratorEvent {
    pub tick: u64,
    pub symbol: u16,
}

#[derive(Clone, Debug)]
pub struct DeterministicRimGenerator {
    recipe: PrimitiveRecipe,
    mode: PluralityMode,
}

impl DeterministicRimGenerator {
    pub fn new(recipe: PrimitiveRecipe, mode: PluralityMode) -> Self {
        Self { recipe, mode }
    }

    pub fn recipe(&self) -> &PrimitiveRecipe {
        &self.recipe
    }

    pub fn mode(&self) -> PluralityMode {
        self.mode
    }

    pub fn symbol_at_tick(&self, tick: u64) -> u16 {
        let alphabet = self.mode.alphabet_size() as u64;
        if alphabet == 0 {
            return 0;
        }

        let tick_lo = tick as u32;
        let tick_hi = (tick >> 32) as u32;

        let seed_fold = fold_seed_bytes(&self.recipe.seed.bytes);

        let phase_a = self
            .recipe
            .phase_bias
            .wrapping_add(self.recipe.v_a.wrapping_mul(tick_lo))
            .wrapping_add(tick_hi.rotate_left(3));

        let phase_c = self
            .recipe
            .phase_bias
            .rotate_left(11)
            .wrapping_add(self.recipe.field_seed)
            .wrapping_sub(self.recipe.v_c.wrapping_mul(tick_lo))
            .wrapping_add(tick_hi.rotate_left(9));

        let align = wrap_distance_q32(phase_a, phase_c);

        let lock_phase = phase_a
            .wrapping_add(phase_c.rotate_left(1))
            .wrapping_add(self.recipe.v_l.wrapping_mul(tick_lo))
            .wrapping_add(self.recipe.delta_turns_q32);

        let k0 = odd_multiplier(self.recipe.field_seed ^ 0x0000_0001);
        let k1 = odd_multiplier(self.recipe.field_seed.rotate_left(7) ^ 0x0000_0003);
        let k2 = odd_multiplier(self.recipe.phase_bias.rotate_left(13) ^ 0x0000_0005);
        let k3 = odd_multiplier((self.recipe.v_a ^ self.recipe.v_c).rotate_left(3) ^ 0x0000_0007);

        let field_a = tri_wave_q32(
            phase_a
                .wrapping_mul(k0)
                .wrapping_add(self.recipe.phase_bias),
        );
        let field_c = tri_wave_q32(
            phase_c
                .wrapping_mul(k1)
                .wrapping_add(self.recipe.field_seed),
        );
        let field_lock = tri_wave_q32(
            lock_phase
                .wrapping_mul(k2)
                .wrapping_add(self.recipe.quant_bias),
        );
        let field_align = tri_wave_q32(
            align
                .rotate_left(5)
                .wrapping_add(tick_lo.rotate_left(11))
                .wrapping_mul(k3),
        );

        let cadence_mix = (field_a as u64)
            .wrapping_add((field_c as u64).rotate_left(7))
            .wrapping_add((field_lock as u64).rotate_left(19))
            ^ (field_align as u64).rotate_left(29)
            ^ seed_fold
            ^ tick.rotate_left(17)
            ^ ((self.recipe.v_l as u64) << 32)
            ^ (self.recipe.delta_turns_q32 as u64);

        let mut mixed = cadence_mix.wrapping_add(self.recipe.quant_bias as u64);
        mixed ^= mixed >> 33;
        mixed = mixed.wrapping_mul(0xff51_afd7_ed55_8ccd);
        mixed ^= mixed >> 29;
        mixed = mixed.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        mixed ^= mixed >> 32;

        let quantized = (mixed % alphabet) as u16;

        if let Some(null_symbol) = self.recipe.null_symbol {
            let null_gate = align <= self.recipe.epsilon.max(1)
                || ((mixed ^ seed_fold) & 0x03ff) == 0;
            if null_gate {
                return null_symbol % self.mode.alphabet_size();
            }
        }

        quantized
    }

    pub fn preview(&self, start_tick: u64, count: usize) -> Vec<GeneratorEvent> {
        (0..count)
            .map(|offset| {
                let tick = start_tick.saturating_add(offset as u64);
                GeneratorEvent {
                    tick,
                    symbol: self.symbol_at_tick(tick),
                }
            })
            .collect()
    }

    pub fn coverage(&self, max_ticks: u64) -> CoverageStats {
        let alphabet = self.mode.alphabet_size() as usize;
        if alphabet == 0 {
            return CoverageStats::default();
        }

        let mut first_occurrence_tick = vec![None; alphabet];
        let mut distinct_symbols_seen = 0usize;

        for tick in 0..max_ticks {
            let symbol = self.symbol_at_tick(tick) as usize;
            if symbol >= alphabet {
                continue;
            }
            if first_occurrence_tick[symbol].is_none() {
                first_occurrence_tick[symbol] = Some(tick);
                distinct_symbols_seen += 1;
                if distinct_symbols_seen == alphabet {
                    break;
                }
            }
        }

        CoverageStats {
            distinct_symbols_seen,
            alphabet_size: alphabet,
            coverage_ppm: (distinct_symbols_seen as u64 * 1_000_000) / alphabet as u64,
            first_occurrence_tick,
        }
    }
}

fn fold_seed_bytes(bytes: &[u8]) -> u64 {
    let mut acc = 0u64;
    for (idx, &byte) in bytes.iter().enumerate() {
        let shift = ((idx % 8) * 8) as u32;
        acc ^= (byte as u64) << shift;
        acc = acc.rotate_left(5) ^ 0x9e37_79b9_7f4a_7c15;
    }
    acc
}

fn odd_multiplier(value: u32) -> u32 {
    let k = value | 1;
    if k == 0 { 1 } else { k }
}

fn wrap_distance_q32(a: u32, b: u32) -> u32 {
    let forward = a.wrapping_sub(b);
    let backward = b.wrapping_sub(a);
    forward.min(backward)
}

fn tri_wave_q32(phase: u32) -> u32 {
    if phase < 0x8000_0000 {
        ((phase as u64) << 1) as u32
    } else {
        (((u32::MAX - phase) as u64) << 1) as u32
    }
}