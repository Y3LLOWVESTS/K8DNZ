// crates/k8dnz-core/src/recipe/defaults.rs

use crate::fixed::turn32::Turn32;
use crate::recipe::recipe::{
    Alphabet, FieldClampParams, FieldParams, FieldWave, FreeOrbitParams, KeystreamMix,
    LockstepParams, PayloadKind, QuantParams, Recipe, ResetMode, RgbRecipe,
};

pub const DEFAULT_RECIPE_VERSION: u16 = 4;
pub const DEFAULT_RECIPE_SEED: u64 = 0xD1CE_BA5E_F00D_CAFE;
pub const DEFAULT_PROFILE_ID_TUNED_V4: u8 = 0;
pub const DEFAULT_QUANT_SHIFT: i64 = 7_141_012;

#[inline]
fn frac_turn(num: u64, den: u64) -> Turn32 {
    let v = ((num << 32) / den) as u32;
    Turn32(v)
}

#[inline]
fn frac_unit32(num: u64, den: u64) -> u32 {
    ((num << 32) / den) as u32
}

pub fn default_free_orbit_params() -> FreeOrbitParams {
    FreeOrbitParams {
        v_a: frac_turn(1, 997),
        v_c: frac_turn(1, 1009),
        phi_a0: frac_turn(0, 1),
        phi_c0: frac_turn(1, 7),
        epsilon: frac_turn(1, 4096),
    }
}

pub fn default_lockstep_params() -> LockstepParams {
    LockstepParams {
        v_l: frac_turn(1, 256),
        delta: frac_turn(1, 2),
        t_step: frac_unit32(1, 128),
    }
}

pub fn default_field_waves() -> Vec<FieldWave> {
    vec![
        FieldWave {
            k_phi: 2,
            k_t: 3,
            k_time: 1,
            phase: 0x1357_9BDF,
            amp: 3200,
        },
        FieldWave {
            k_phi: 3,
            k_t: 5,
            k_time: 2,
            phase: 0x2468_ACED,
            amp: 2600,
        },
        FieldWave {
            k_phi: 4,
            k_t: 2,
            k_time: 3,
            phase: 0x0BAD_F00D,
            amp: -2100,
        },
        FieldWave {
            k_phi: 1,
            k_t: 1,
            k_time: 13,
            phase: 0xC001_D00D,
            amp: 900,
        },
        FieldWave {
            k_phi: 6,
            k_t: 7,
            k_time: 5,
            phase: 0xA5A5_5A5A,
            amp: -1700,
        },
    ]
}

pub fn default_field_params() -> FieldParams {
    FieldParams {
        waves: default_field_waves(),
    }
}

pub fn default_field_clamp() -> FieldClampParams {
    FieldClampParams {
        min: -147_728_900,
        max: 80_783_500,
    }
}

pub fn default_quant() -> QuantParams {
    QuantParams {
        min: -147_728_900,
        max: 80_783_500,
        shift: DEFAULT_QUANT_SHIFT,
    }
}

pub fn default_rgb_recipe() -> RgbRecipe {
    RgbRecipe::default()
}

pub fn default_recipe() -> Recipe {
    Recipe {
        version: DEFAULT_RECIPE_VERSION,
        seed: DEFAULT_RECIPE_SEED,
        alphabet: Alphabet::N16,
        reset_mode: ResetMode::FromLockstep,
        keystream_mix: KeystreamMix::None,
        payload_kind: PayloadKind::CipherXor,
        free: default_free_orbit_params(),
        lock: default_lockstep_params(),
        field: default_field_params(),
        field_clamp: default_field_clamp(),
        quant: default_quant(),
        rgb: default_rgb_recipe(),
    }
}

pub fn same_free(a: &FreeOrbitParams, b: &FreeOrbitParams) -> bool {
    a.phi_a0 == b.phi_a0
        && a.phi_c0 == b.phi_c0
        && a.v_a == b.v_a
        && a.v_c == b.v_c
        && a.epsilon == b.epsilon
}

pub fn same_lock(a: &LockstepParams, b: &LockstepParams) -> bool {
    a.v_l == b.v_l && a.delta == b.delta && a.t_step == b.t_step
}

pub fn same_wave(a: &FieldWave, b: &FieldWave) -> bool {
    a.k_phi == b.k_phi
        && a.k_t == b.k_t
        && a.k_time == b.k_time
        && a.phase == b.phase
        && a.amp == b.amp
}

pub fn same_field(a: &FieldParams, b: &FieldParams) -> bool {
    a.waves.len() == b.waves.len()
        && a.waves
            .iter()
            .zip(b.waves.iter())
            .all(|(lhs, rhs)| same_wave(lhs, rhs))
}

pub fn same_field_clamp(a: &FieldClampParams, b: &FieldClampParams) -> bool {
    a.min == b.min && a.max == b.max
}

pub fn same_quant(a: &QuantParams, b: &QuantParams) -> bool {
    a.min == b.min && a.max == b.max && a.shift == b.shift
}

pub fn same_rgb(a: &RgbRecipe, b: &RgbRecipe) -> bool {
    a.backend == b.backend
        && a.alt_mode == b.alt_mode
        && a.base_a == b.base_a
        && a.base_c == b.base_c
        && a.g_step == b.g_step
        && a.p_scale == b.p_scale
}

pub fn recipe_matches_default_body_profile(recipe: &Recipe) -> bool {
    let d = default_recipe();
    same_free(&recipe.free, &d.free)
        && same_lock(&recipe.lock, &d.lock)
        && same_field(&recipe.field, &d.field)
        && same_field_clamp(&recipe.field_clamp, &d.field_clamp)
        && same_quant(&recipe.quant, &d.quant)
}

pub fn recipe_matches_default_profile(recipe: &Recipe) -> bool {
    let d = default_recipe();
    recipe.version == d.version
        && recipe.seed == d.seed
        && recipe.alphabet == d.alphabet
        && recipe.reset_mode == d.reset_mode
        && recipe.keystream_mix == d.keystream_mix
        && recipe.payload_kind == d.payload_kind
        && recipe_matches_default_body_profile(recipe)
        && same_rgb(&recipe.rgb, &d.rgb)
}
