use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use k8dnz_cli::cmd::timeexp::{fit, replay};
use k8dnz_core::timeexp::{
    symbols_to_bytes, DeterministicRimGenerator, PluralityMode, PrimitiveRecipe,
};

#[test]
fn timeexp_cli_fit_then_replay_roundtrips_bytes() {
    let base = std::env::temp_dir().join(format!(
        "k8dnz_timeexp_smoke_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before unix epoch")
            .as_nanos()
    ));
    fs::create_dir_all(&base).expect("create temp root");

    let input_path = base.join("input.bin");
    let run_dir = base.join("run");

    let mode = PluralityMode::FourBit;
    let generator = DeterministicRimGenerator::new(PrimitiveRecipe::stub(), mode);
    let source_symbols: Vec<u16> = generator
        .preview(0, 24)
        .into_iter()
        .map(|event| event.symbol)
        .collect();
    let input_bytes = symbols_to_bytes(&source_symbols, mode).expect("build source bytes");

    fs::write(&input_path, &input_bytes).expect("write input bytes");

    let fit_args = vec![
        input_path.display().to_string(),
        "4".to_string(),
        run_dir.display().to_string(),
        "50000".to_string(),
    ];
    fit::run(&fit_args).expect("timeexp fit should succeed");

    let replay_args = vec![run_dir.display().to_string()];
    replay::run(&replay_args).expect("timeexp replay should succeed");

    let replayed = fs::read(run_dir.join("replay.bin")).expect("read replay output");
    assert_eq!(replayed, input_bytes, "CLI replay bytes should match input");

    let report = fs::read_to_string(run_dir.join("report.txt")).expect("read report");
    assert!(
        report.contains("exact_replay=true") || report.contains("replay_exact=true"),
        "report should record exact replay truth",
    );

    let _ = fs::remove_file(PathBuf::from(&input_path));
    let _ = fs::remove_dir_all(&base);
}
