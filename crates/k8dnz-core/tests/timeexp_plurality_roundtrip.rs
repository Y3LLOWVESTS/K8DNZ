use k8dnz_core::timeexp::{bytes_to_symbols, symbols_to_bytes, PluralityMode};

#[test]
fn plurality_byte_symbol_byte_roundtrips() {
    let input = vec![0x00, 0x01, 0x7f, 0x80, 0xab, 0xff, 0x35, 0xc2];

    let cases = [
        (PluralityMode::OneBit, input.len() * 8),
        (PluralityMode::TwoBit, input.len() * 4),
        (PluralityMode::FourBit, input.len() * 2),
        (PluralityMode::EightBit, input.len()),
    ];

    for (mode, expected_symbol_count) in cases {
        let symbols = bytes_to_symbols(&input, mode);
        assert_eq!(
            symbols.len(),
            expected_symbol_count,
            "unexpected symbol count for {}",
            mode,
        );

        let rebuilt = symbols_to_bytes(&symbols, mode)
            .unwrap_or_else(|err| panic!("roundtrip failed for {}: {}", mode, err));

        assert_eq!(rebuilt, input, "roundtrip bytes differ for {}", mode);
    }
}
