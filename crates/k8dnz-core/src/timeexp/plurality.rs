use crate::timeexp::types::PluralityMode;

pub fn bytes_to_symbols(input: &[u8], mode: PluralityMode) -> Vec<u16> {
    match mode {
        PluralityMode::OneBit => {
            let mut out = Vec::with_capacity(input.len() * 8);
            for &byte in input {
                for shift in (0..8).rev() {
                    out.push(((byte >> shift) & 1) as u16);
                }
            }
            out
        }
        PluralityMode::TwoBit => {
            let mut out = Vec::with_capacity(input.len() * 4);
            for &byte in input {
                out.push(((byte >> 6) & 0b11) as u16);
                out.push(((byte >> 4) & 0b11) as u16);
                out.push(((byte >> 2) & 0b11) as u16);
                out.push((byte & 0b11) as u16);
            }
            out
        }
        PluralityMode::FourBit => {
            let mut out = Vec::with_capacity(input.len() * 2);
            for &byte in input {
                out.push(((byte >> 4) & 0x0f) as u16);
                out.push((byte & 0x0f) as u16);
            }
            out
        }
        PluralityMode::EightBit => input.iter().map(|&byte| byte as u16).collect(),
    }
}

pub fn symbols_to_bytes(symbols: &[u16], mode: PluralityMode) -> Result<Vec<u8>, String> {
    match mode {
        PluralityMode::OneBit => encode_one_bit(symbols),
        PluralityMode::TwoBit => encode_two_bit(symbols),
        PluralityMode::FourBit => encode_four_bit(symbols),
        PluralityMode::EightBit => encode_eight_bit(symbols),
    }
}

pub fn bytes_len_from_symbol_count(symbol_count: usize, mode: PluralityMode) -> Result<usize, String> {
    match mode {
        PluralityMode::OneBit => {
            if symbol_count % 8 != 0 {
                return Err(format!(
                    "1-bit symbol stream length {} is not divisible by 8",
                    symbol_count
                ));
            }
            Ok(symbol_count / 8)
        }
        PluralityMode::TwoBit => {
            if symbol_count % 4 != 0 {
                return Err(format!(
                    "2-bit symbol stream length {} is not divisible by 4",
                    symbol_count
                ));
            }
            Ok(symbol_count / 4)
        }
        PluralityMode::FourBit => {
            if symbol_count % 2 != 0 {
                return Err(format!(
                    "4-bit symbol stream length {} is not divisible by 2",
                    symbol_count
                ));
            }
            Ok(symbol_count / 2)
        }
        PluralityMode::EightBit => Ok(symbol_count),
    }
}

fn encode_one_bit(symbols: &[u16]) -> Result<Vec<u8>, String> {
    if symbols.len() % 8 != 0 {
        return Err("1-bit symbol stream length must be divisible by 8".into());
    }

    let mut out = Vec::with_capacity(symbols.len() / 8);
    for (chunk_index, chunk) in symbols.chunks_exact(8).enumerate() {
        let mut byte = 0u8;
        for (bit_index, &symbol) in chunk.iter().enumerate() {
            if symbol > 1 {
                return Err(format!(
                    "invalid 1-bit symbol at absolute offset {}: {}",
                    chunk_index * 8 + bit_index,
                    symbol
                ));
            }
            byte |= (symbol as u8) << (7 - bit_index);
        }
        out.push(byte);
    }

    Ok(out)
}

fn encode_two_bit(symbols: &[u16]) -> Result<Vec<u8>, String> {
    if symbols.len() % 4 != 0 {
        return Err("2-bit symbol stream length must be divisible by 4".into());
    }

    let mut out = Vec::with_capacity(symbols.len() / 4);
    for (chunk_index, chunk) in symbols.chunks_exact(4).enumerate() {
        let mut byte = 0u8;
        for (pair_index, &symbol) in chunk.iter().enumerate() {
            if symbol > 3 {
                return Err(format!(
                    "invalid 2-bit symbol at absolute offset {}: {}",
                    chunk_index * 4 + pair_index,
                    symbol
                ));
            }
            byte |= (symbol as u8) << (6 - pair_index * 2);
        }
        out.push(byte);
    }

    Ok(out)
}

fn encode_four_bit(symbols: &[u16]) -> Result<Vec<u8>, String> {
    if symbols.len() % 2 != 0 {
        return Err("4-bit symbol stream length must be divisible by 2".into());
    }

    let mut out = Vec::with_capacity(symbols.len() / 2);
    for (chunk_index, chunk) in symbols.chunks_exact(2).enumerate() {
        let hi = chunk[0];
        let lo = chunk[1];
        if hi > 15 {
            return Err(format!(
                "invalid 4-bit symbol at absolute offset {}: {}",
                chunk_index * 2,
                hi
            ));
        }
        if lo > 15 {
            return Err(format!(
                "invalid 4-bit symbol at absolute offset {}: {}",
                chunk_index * 2 + 1,
                lo
            ));
        }
        out.push(((hi as u8) << 4) | (lo as u8));
    }

    Ok(out)
}

fn encode_eight_bit(symbols: &[u16]) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(symbols.len());
    for (idx, &symbol) in symbols.iter().enumerate() {
        if symbol > 255 {
            return Err(format!(
                "invalid 8-bit symbol at absolute offset {}: {}",
                idx, symbol
            ));
        }
        out.push(symbol as u8);
    }
    Ok(out)
}