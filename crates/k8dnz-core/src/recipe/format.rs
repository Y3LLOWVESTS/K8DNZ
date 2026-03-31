// crates/k8dnz-core/src/recipe/format.rs

use crate::error::{K8Error, Result};
use crate::fixed::turn32::Turn32;
use crate::recipe::checksum::{blake3_16, crc32};
use crate::recipe::defaults::{
    default_recipe, recipe_matches_default_profile, same_field, same_field_clamp, same_free,
    same_lock, same_quant, same_rgb, DEFAULT_PROFILE_ID_TUNED_V4,
};
use crate::recipe::recipe::*;

const MAGIC: &[u8; 4] = b"K8R1";
const MINIMAL_MAGIC: &[u8; 4] = b"K8P1";
const MINIMAL_FORMAT_VERSION: u8 = 1;

const MASK_VERSION: u32 = 1 << 0;
const MASK_SEED: u32 = 1 << 1;
const MASK_FREE_PHI_A0: u32 = 1 << 2;
const MASK_FREE_PHI_C0: u32 = 1 << 3;
const MASK_FREE_V_A: u32 = 1 << 4;
const MASK_FREE_V_C: u32 = 1 << 5;
const MASK_FREE_EPSILON: u32 = 1 << 6;
const MASK_LOCK_V_L: u32 = 1 << 7;
const MASK_LOCK_DELTA: u32 = 1 << 8;
const MASK_LOCK_T_STEP: u32 = 1 << 9;
const MASK_FIELD_CLAMP: u32 = 1 << 10;
const MASK_QUANT_RANGE: u32 = 1 << 11;
const MASK_QUANT_SHIFT: u32 = 1 << 12;
const MASK_WAVES: u32 = 1 << 13;
const MASK_RGB: u32 = 1 << 14;
const MASK_QUANT_FOLLOWS_CLAMP: u32 = 1 << 15;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecipeByteBreakdown {
    pub standard_k8r1_bytes: usize,
    pub minimal_production_bytes: usize,
    pub minimal_savings_bytes: usize,
}

/// Minimal binary-stable format (owned).
/// Layout (little-endian):
/// MAGIC[4]
/// version:u16
/// flags:u16          (alphabet/reset_mode/keystream_mix/payload_kind)
/// seed:u64
/// free: phi_a0:u32 phi_c0:u32 v_a:u32 v_c:u32 epsilon:u32
/// lock: v_l:u32 delta:u32 t_step:u32
/// [v3+] field_clamp: fmin:i64 fmax:i64
/// [v2+] quant: qmin:i64 qmax:i64
/// [v4+] qshift:i64
/// waves_len:u16
/// waves: repeated { k_phi:u32 k_t:u32 k_time:u32 phase:u32 amp:i32 }
/// crc32:u32          (over everything before crc32)
/// blake3_16:[16]     (over everything before blake3)
///
/// NOTE: RGB params are currently NOT encoded in this binary format.
/// They are injected via defaults on decode() for back-compat.
pub fn encode(r: &Recipe) -> Vec<u8> {
    let mut b = Vec::with_capacity(256);
    b.extend_from_slice(MAGIC);

    b.extend_from_slice(&r.version.to_le_bytes());

    let flags: u16 = pack_flags(r.alphabet, r.reset_mode, r.keystream_mix, r.payload_kind);
    b.extend_from_slice(&flags.to_le_bytes());

    b.extend_from_slice(&r.seed.to_le_bytes());

    b.extend_from_slice(&r.free.phi_a0.0.to_le_bytes());
    b.extend_from_slice(&r.free.phi_c0.0.to_le_bytes());
    b.extend_from_slice(&r.free.v_a.0.to_le_bytes());
    b.extend_from_slice(&r.free.v_c.0.to_le_bytes());
    b.extend_from_slice(&r.free.epsilon.0.to_le_bytes());

    b.extend_from_slice(&r.lock.v_l.0.to_le_bytes());
    b.extend_from_slice(&r.lock.delta.0.to_le_bytes());
    b.extend_from_slice(&r.lock.t_step.to_le_bytes());

    if r.version >= 3 {
        b.extend_from_slice(&r.field_clamp.min.to_le_bytes());
        b.extend_from_slice(&r.field_clamp.max.to_le_bytes());
    }

    if r.version >= 2 {
        b.extend_from_slice(&r.quant.min.to_le_bytes());
        b.extend_from_slice(&r.quant.max.to_le_bytes());
    }

    if r.version >= 4 {
        b.extend_from_slice(&r.quant.shift.to_le_bytes());
    }

    let waves_len: u16 = r.field.waves.len().min(u16::MAX as usize) as u16;
    b.extend_from_slice(&waves_len.to_le_bytes());
    for w in r.field.waves.iter().take(waves_len as usize) {
        b.extend_from_slice(&w.k_phi.to_le_bytes());
        b.extend_from_slice(&w.k_t.to_le_bytes());
        b.extend_from_slice(&w.k_time.to_le_bytes());
        b.extend_from_slice(&w.phase.to_le_bytes());
        b.extend_from_slice(&w.amp.to_le_bytes());
    }

    let c = crc32(&b);
    b.extend_from_slice(&c.to_le_bytes());

    let h = blake3_16(&b);
    b.extend_from_slice(&h);

    b
}

pub fn decode(bytes: &[u8]) -> Result<Recipe> {
    let mut i = 0usize;
    if bytes.len() < 4 || &bytes[0..4] != MAGIC {
        return Err(K8Error::RecipeFormat("bad magic".into()));
    }
    i += 4;

    let version = read_u16(bytes, &mut i)?;
    let flags = read_u16(bytes, &mut i)?;
    let (alphabet, reset_mode, keystream_mix, payload_kind) = unpack_flags(flags)?;

    let seed = read_u64(bytes, &mut i)?;

    let phi_a0 = Turn32(read_u32(bytes, &mut i)?);
    let phi_c0 = Turn32(read_u32(bytes, &mut i)?);
    let v_a = Turn32(read_u32(bytes, &mut i)?);
    let v_c = Turn32(read_u32(bytes, &mut i)?);
    let epsilon = Turn32(read_u32(bytes, &mut i)?);

    let v_l = Turn32(read_u32(bytes, &mut i)?);
    let delta = Turn32(read_u32(bytes, &mut i)?);
    let t_step = read_u32(bytes, &mut i)?;

    let mut field_clamp = FieldClampParams {
        min: -100_000_000,
        max: 100_000_000,
    };
    let mut quant = QuantParams {
        min: -100_000_000,
        max: 100_000_000,
        shift: 0,
    };

    if version >= 3 {
        if bytes.len() < i + 16 {
            return Err(K8Error::RecipeFormat(
                "unexpected eof reading field_clamp".into(),
            ));
        }
        field_clamp.min = read_i64(bytes, &mut i)?;
        field_clamp.max = read_i64(bytes, &mut i)?;
    }

    if version >= 2 {
        if bytes.len() < i + 16 {
            return Err(K8Error::RecipeFormat("unexpected eof reading quant".into()));
        }
        quant.min = read_i64(bytes, &mut i)?;
        quant.max = read_i64(bytes, &mut i)?;
    }

    if version >= 4 {
        if bytes.len() < i + 8 {
            return Err(K8Error::RecipeFormat(
                "unexpected eof reading qshift".into(),
            ));
        }
        quant.shift = read_i64(bytes, &mut i)?;
    } else {
        quant.shift = 0;
    }

    let waves_len = read_u16(bytes, &mut i)? as usize;
    let mut waves = Vec::with_capacity(waves_len);
    for _ in 0..waves_len {
        let k_phi = read_u32(bytes, &mut i)?;
        let k_t = read_u32(bytes, &mut i)?;
        let k_time = read_u32(bytes, &mut i)?;
        let phase = read_u32(bytes, &mut i)?;
        let amp = read_i32(bytes, &mut i)?;
        waves.push(FieldWave {
            k_phi,
            k_t,
            k_time,
            phase,
            amp,
        });
    }

    let crc_expected = read_u32(bytes, &mut i)?;
    let crc_actual = crc32(&bytes[0..(i - 4)]);
    if crc_expected != crc_actual {
        return Err(K8Error::RecipeFormat("crc32 mismatch".into()));
    }

    if bytes.len() < i + 16 {
        return Err(K8Error::RecipeFormat("missing blake3".into()));
    }
    let mut h_expected = [0u8; 16];
    h_expected.copy_from_slice(&bytes[i..i + 16]);
    let h_actual = blake3_16(&bytes[0..i]);
    if h_expected != h_actual {
        return Err(K8Error::RecipeFormat("blake3 mismatch".into()));
    }

    Ok(Recipe {
        version,
        seed,
        alphabet,
        reset_mode,
        keystream_mix,
        payload_kind,
        free: FreeOrbitParams {
            phi_a0,
            phi_c0,
            v_a,
            v_c,
            epsilon,
        },
        lock: LockstepParams { v_l, delta, t_step },
        field: FieldParams { waves },
        field_clamp,
        quant,
        rgb: RgbRecipe::default(),
    })
}

pub fn encode_minimal_production(r: &Recipe) -> Vec<u8> {
    let base = default_recipe();

    let mut flags: u8 = 0;
    flags |= match r.alphabet {
        Alphabet::N16 => 0u8,
    };
    flags |= (match r.reset_mode {
        ResetMode::HoldAandC => 0u8,
        ResetMode::FromLockstep => 1u8,
    } & 0x03)
        << 1;
    flags |= (match r.keystream_mix {
        KeystreamMix::None => 0u8,
        KeystreamMix::SplitMix64 => 1u8,
    } & 0x03)
        << 3;
    flags |= (match r.payload_kind {
        PayloadKind::CipherXor => 0u8,
        PayloadKind::ResidualXor => 1u8,
    } & 0x03)
        << 5;

    let mut mask = 0u32;
    if r.version != base.version {
        mask |= MASK_VERSION;
    }
    if r.seed != base.seed {
        mask |= MASK_SEED;
    }
    if r.free.phi_a0 != base.free.phi_a0 {
        mask |= MASK_FREE_PHI_A0;
    }
    if r.free.phi_c0 != base.free.phi_c0 {
        mask |= MASK_FREE_PHI_C0;
    }
    if r.free.v_a != base.free.v_a {
        mask |= MASK_FREE_V_A;
    }
    if r.free.v_c != base.free.v_c {
        mask |= MASK_FREE_V_C;
    }
    if r.free.epsilon != base.free.epsilon {
        mask |= MASK_FREE_EPSILON;
    }
    if r.lock.v_l != base.lock.v_l {
        mask |= MASK_LOCK_V_L;
    }
    if r.lock.delta != base.lock.delta {
        mask |= MASK_LOCK_DELTA;
    }
    if r.lock.t_step != base.lock.t_step {
        mask |= MASK_LOCK_T_STEP;
    }
    if !same_field_clamp(&r.field_clamp, &base.field_clamp) {
        mask |= MASK_FIELD_CLAMP;
    }
    if r.quant.min == r.field_clamp.min && r.quant.max == r.field_clamp.max {
        mask |= MASK_QUANT_FOLLOWS_CLAMP;
    } else if r.quant.min != base.quant.min || r.quant.max != base.quant.max {
        mask |= MASK_QUANT_RANGE;
    }
    if r.quant.shift != base.quant.shift {
        mask |= MASK_QUANT_SHIFT;
    }
    if !same_field(&r.field, &base.field) {
        mask |= MASK_WAVES;
    }
    if !same_rgb(&r.rgb, &base.rgb) {
        mask |= MASK_RGB;
    }

    let mut b = Vec::with_capacity(128);
    b.extend_from_slice(MINIMAL_MAGIC);
    b.push(MINIMAL_FORMAT_VERSION);
    b.push(DEFAULT_PROFILE_ID_TUNED_V4);
    b.push(flags);
    b.extend_from_slice(&mask.to_le_bytes());

    if (mask & MASK_VERSION) != 0 {
        put_uvar(&mut b, r.version as u64);
    }
    if (mask & MASK_SEED) != 0 {
        put_uvar(&mut b, r.seed);
    }
    if (mask & MASK_FREE_PHI_A0) != 0 {
        put_uvar(&mut b, r.free.phi_a0.0 as u64);
    }
    if (mask & MASK_FREE_PHI_C0) != 0 {
        put_uvar(&mut b, r.free.phi_c0.0 as u64);
    }
    if (mask & MASK_FREE_V_A) != 0 {
        put_uvar(&mut b, r.free.v_a.0 as u64);
    }
    if (mask & MASK_FREE_V_C) != 0 {
        put_uvar(&mut b, r.free.v_c.0 as u64);
    }
    if (mask & MASK_FREE_EPSILON) != 0 {
        put_uvar(&mut b, r.free.epsilon.0 as u64);
    }
    if (mask & MASK_LOCK_V_L) != 0 {
        put_uvar(&mut b, r.lock.v_l.0 as u64);
    }
    if (mask & MASK_LOCK_DELTA) != 0 {
        put_uvar(&mut b, r.lock.delta.0 as u64);
    }
    if (mask & MASK_LOCK_T_STEP) != 0 {
        put_uvar(&mut b, r.lock.t_step as u64);
    }
    if (mask & MASK_FIELD_CLAMP) != 0 {
        put_ivar(&mut b, r.field_clamp.min);
        put_ivar(&mut b, r.field_clamp.max);
    }
    if (mask & MASK_QUANT_RANGE) != 0 {
        put_ivar(&mut b, r.quant.min);
        put_ivar(&mut b, r.quant.max);
    }
    if (mask & MASK_QUANT_SHIFT) != 0 {
        put_ivar(&mut b, r.quant.shift);
    }
    if (mask & MASK_WAVES) != 0 {
        put_uvar(&mut b, r.field.waves.len() as u64);
        for w in &r.field.waves {
            put_uvar(&mut b, w.k_phi as u64);
            put_uvar(&mut b, w.k_t as u64);
            put_uvar(&mut b, w.k_time as u64);
            put_uvar(&mut b, w.phase as u64);
            put_ivar(&mut b, w.amp as i64);
        }
    }
    if (mask & MASK_RGB) != 0 {
        put_uvar(&mut b, r.rgb.backend as u64);
        put_uvar(&mut b, r.rgb.alt_mode as u64);
        b.extend_from_slice(&r.rgb.base_a);
        b.extend_from_slice(&r.rgb.base_c);
        put_ivar(&mut b, r.rgb.g_step as i64);
        put_ivar(&mut b, r.rgb.p_scale as i64);
    }

    let checksum = crc32(&b);
    b.extend_from_slice(&checksum.to_le_bytes());
    b
}

pub fn decode_minimal_production(bytes: &[u8]) -> Result<Recipe> {
    if bytes.len() < 11 || &bytes[0..4] != MINIMAL_MAGIC {
        return Err(K8Error::RecipeFormat("bad minimal production magic".into()));
    }
    if bytes[4] != MINIMAL_FORMAT_VERSION {
        return Err(K8Error::RecipeFormat("unsupported minimal production version".into()));
    }
    if bytes.len() < 4 + 1 + 1 + 1 + 4 + 4 {
        return Err(K8Error::RecipeFormat("minimal production payload too small".into()));
    }

    let checksum_off = bytes.len().saturating_sub(4);
    let expected = u32::from_le_bytes(
        bytes[checksum_off..]
            .try_into()
            .map_err(|_| K8Error::RecipeFormat("bad minimal checksum slice".into()))?,
    );
    let actual = crc32(&bytes[..checksum_off]);
    if expected != actual {
        return Err(K8Error::RecipeFormat("minimal production crc32 mismatch".into()));
    }

    let profile_id = bytes[5];
    if profile_id != DEFAULT_PROFILE_ID_TUNED_V4 {
        return Err(K8Error::RecipeFormat("unknown minimal profile id".into()));
    }

    let flags = bytes[6];
    let mut i = 7usize;
    let mask = read_u32(bytes, &mut i)?;

    let mut out = default_recipe();
    out.alphabet = match flags & 0x01 {
        0 => Alphabet::N16,
        _ => return Err(K8Error::RecipeFormat("unknown minimal alphabet".into())),
    };
    out.reset_mode = match (flags >> 1) & 0x03 {
        0 => ResetMode::HoldAandC,
        1 => ResetMode::FromLockstep,
        _ => return Err(K8Error::RecipeFormat("unknown minimal reset mode".into())),
    };
    out.keystream_mix = match (flags >> 3) & 0x03 {
        0 => KeystreamMix::None,
        1 => KeystreamMix::SplitMix64,
        _ => return Err(K8Error::RecipeFormat("unknown minimal keystream mix".into())),
    };
    out.payload_kind = match (flags >> 5) & 0x03 {
        0 => PayloadKind::CipherXor,
        1 => PayloadKind::ResidualXor,
        _ => return Err(K8Error::RecipeFormat("unknown minimal payload kind".into())),
    };

    if (mask & MASK_VERSION) != 0 {
        out.version = read_uvar(bytes, &mut i)? as u16;
    }
    if (mask & MASK_SEED) != 0 {
        out.seed = read_uvar(bytes, &mut i)?;
    }
    if (mask & MASK_FREE_PHI_A0) != 0 {
        out.free.phi_a0 = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_FREE_PHI_C0) != 0 {
        out.free.phi_c0 = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_FREE_V_A) != 0 {
        out.free.v_a = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_FREE_V_C) != 0 {
        out.free.v_c = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_FREE_EPSILON) != 0 {
        out.free.epsilon = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_LOCK_V_L) != 0 {
        out.lock.v_l = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_LOCK_DELTA) != 0 {
        out.lock.delta = Turn32(read_uvar(bytes, &mut i)? as u32);
    }
    if (mask & MASK_LOCK_T_STEP) != 0 {
        out.lock.t_step = read_uvar(bytes, &mut i)? as u32;
    }
    if (mask & MASK_FIELD_CLAMP) != 0 {
        out.field_clamp.min = read_ivar(bytes, &mut i)?;
        out.field_clamp.max = read_ivar(bytes, &mut i)?;
    }
    if (mask & MASK_QUANT_FOLLOWS_CLAMP) != 0 {
        out.quant.min = out.field_clamp.min;
        out.quant.max = out.field_clamp.max;
    } else if (mask & MASK_QUANT_RANGE) != 0 {
        out.quant.min = read_ivar(bytes, &mut i)?;
        out.quant.max = read_ivar(bytes, &mut i)?;
    }
    if (mask & MASK_QUANT_SHIFT) != 0 {
        out.quant.shift = read_ivar(bytes, &mut i)?;
    }
    if (mask & MASK_WAVES) != 0 {
        let wave_len = read_uvar(bytes, &mut i)? as usize;
        let mut waves = Vec::with_capacity(wave_len);
        for _ in 0..wave_len {
            waves.push(FieldWave {
                k_phi: read_uvar(bytes, &mut i)? as u32,
                k_t: read_uvar(bytes, &mut i)? as u32,
                k_time: read_uvar(bytes, &mut i)? as u32,
                phase: read_uvar(bytes, &mut i)? as u32,
                amp: read_ivar(bytes, &mut i)? as i32,
            });
        }
        out.field = FieldParams { waves };
    }
    if (mask & MASK_RGB) != 0 {
        out.rgb.backend = read_uvar(bytes, &mut i)? as u8;
        out.rgb.alt_mode = read_uvar(bytes, &mut i)? as u8;
        need(bytes, i, 6)?;
        out.rgb.base_a.copy_from_slice(&bytes[i..i + 3]);
        i += 3;
        out.rgb.base_c.copy_from_slice(&bytes[i..i + 3]);
        i += 3;
        out.rgb.g_step = read_ivar(bytes, &mut i)? as i16;
        out.rgb.p_scale = read_ivar(bytes, &mut i)? as i16;
    }

    if i != checksum_off {
        return Err(K8Error::RecipeFormat(
            "unexpected trailing bytes in minimal production payload".into(),
        ));
    }

    Ok(out)
}

pub fn recipe_byte_breakdown(r: &Recipe) -> RecipeByteBreakdown {
    let standard_k8r1_bytes = encode(r).len();
    let minimal_production_bytes = encode_minimal_production(r).len();
    let minimal_savings_bytes = standard_k8r1_bytes.saturating_sub(minimal_production_bytes);
    RecipeByteBreakdown {
        standard_k8r1_bytes,
        minimal_production_bytes,
        minimal_savings_bytes,
    }
}

pub fn recipe_id_16(r: &Recipe) -> [u8; 16] {
    let enc = encode(r);
    enc[enc.len() - 16..].try_into().unwrap()
}

pub fn recipe_id_hex(r: &Recipe) -> String {
    let id = recipe_id_16(r);
    hex16(&id)
}

pub fn recipe_id_16_from_encoded(encoded: &[u8]) -> Result<[u8; 16]> {
    if encoded.len() >= 16 {
        if &encoded[0..4] == MAGIC {
            let mut out = [0u8; 16];
            out.copy_from_slice(&encoded[encoded.len() - 16..]);
            return Ok(out);
        }
    }

    if encoded.len() >= 4 && &encoded[0..4] == MINIMAL_MAGIC {
        return Ok(blake3_16(encoded));
    }

    Err(K8Error::RecipeFormat(
        "encoded recipe too small or unknown format for id".into(),
    ))
}

pub fn recipe_is_default_profile(r: &Recipe) -> bool {
    recipe_matches_default_profile(r)
}

fn hex16(id: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(32);
    for &b in id {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0F) as usize] as char);
    }
    s
}

fn pack_flags(a: Alphabet, r: ResetMode, m: KeystreamMix, p: PayloadKind) -> u16 {
    let a_bits: u16 = match a {
        Alphabet::N16 => 0u16,
    };

    let r_bits: u8 = match r {
        ResetMode::HoldAandC => 0u8,
        ResetMode::FromLockstep => 1u8,
    };

    let m_bits: u8 = match m {
        KeystreamMix::None => 0u8,
        KeystreamMix::SplitMix64 => 1u8,
    };

    let p_bits: u8 = match p {
        PayloadKind::CipherXor => 0u8,
        PayloadKind::ResidualXor => 1u8,
    };

    let hi: u8 = (r_bits & 0x03) | ((m_bits & 0x03) << 2) | ((p_bits & 0x03) << 4);
    a_bits | ((hi as u16) << 8)
}

fn unpack_flags(flags: u16) -> Result<(Alphabet, ResetMode, KeystreamMix, PayloadKind)> {
    let a = match flags & 0x00FF {
        0 => Alphabet::N16,
        _ => return Err(K8Error::RecipeFormat("unknown alphabet".into())),
    };

    let hi: u8 = ((flags >> 8) & 0x00FF) as u8;

    let r_bits = hi & 0x03;
    let m_bits = (hi >> 2) & 0x03;
    let p_bits = (hi >> 4) & 0x03;

    let r = match r_bits {
        0 => ResetMode::HoldAandC,
        1 => ResetMode::FromLockstep,
        _ => return Err(K8Error::RecipeFormat("unknown reset mode".into())),
    };

    let m = match m_bits {
        0 => KeystreamMix::None,
        1 => KeystreamMix::SplitMix64,
        _ => return Err(K8Error::RecipeFormat("unknown keystream mix".into())),
    };

    let p = match p_bits {
        0 => PayloadKind::CipherXor,
        1 => PayloadKind::ResidualXor,
        _ => return Err(K8Error::RecipeFormat("unknown payload kind".into())),
    };

    Ok((a, r, m, p))
}

fn put_uvar(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_ivar(out: &mut Vec<u8>, v: i64) {
    let zigzag = ((v << 1) ^ (v >> 63)) as u64;
    put_uvar(out, zigzag);
}

fn read_uvar(bytes: &[u8], i: &mut usize) -> Result<u64> {
    let mut shift = 0u32;
    let mut out = 0u64;
    loop {
        let b = read_u8(bytes, i)?;
        out |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(out);
        }
        shift += 7;
        if shift >= 64 {
            return Err(K8Error::RecipeFormat("uvar too large".into()));
        }
    }
}

fn read_ivar(bytes: &[u8], i: &mut usize) -> Result<i64> {
    let u = read_uvar(bytes, i)?;
    Ok(((u >> 1) as i64) ^ (-((u & 1) as i64)))
}

fn need(bytes: &[u8], i: usize, n: usize) -> Result<()> {
    if bytes.len() < i + n {
        return Err(K8Error::RecipeFormat("unexpected eof".into()));
    }
    Ok(())
}

fn read_u8(bytes: &[u8], i: &mut usize) -> Result<u8> {
    need(bytes, *i, 1)?;
    let v = bytes[*i];
    *i += 1;
    Ok(v)
}

fn read_u16(bytes: &[u8], i: &mut usize) -> Result<u16> {
    need(bytes, *i, 2)?;
    let v = u16::from_le_bytes(bytes[*i..*i + 2].try_into().unwrap());
    *i += 2;
    Ok(v)
}

fn read_u32(bytes: &[u8], i: &mut usize) -> Result<u32> {
    need(bytes, *i, 4)?;
    let v = u32::from_le_bytes(bytes[*i..*i + 4].try_into().unwrap());
    *i += 4;
    Ok(v)
}

fn read_u64(bytes: &[u8], i: &mut usize) -> Result<u64> {
    need(bytes, *i, 8)?;
    let v = u64::from_le_bytes(bytes[*i..*i + 8].try_into().unwrap());
    *i += 8;
    Ok(v)
}

fn read_i32(bytes: &[u8], i: &mut usize) -> Result<i32> {
    need(bytes, *i, 4)?;
    let v = i32::from_le_bytes(bytes[*i..*i + 4].try_into().unwrap());
    *i += 4;
    Ok(v)
}

fn read_i64(bytes: &[u8], i: &mut usize) -> Result<i64> {
    need(bytes, *i, 8)?;
    let v = i64::from_le_bytes(bytes[*i..*i + 8].try_into().unwrap());
    *i += 8;
    Ok(v)
}
