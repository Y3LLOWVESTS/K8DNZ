use k8dnz_core::timeexp::{
    fit_first_future_hits, into_run_artifacts, DeterministicRimGenerator, PluralityMode,
    PrimitiveRecipe,
};

#[test]
fn identical_recipe_seed_and_mode_are_deterministic() {
    let recipe = PrimitiveRecipe::stub();
    let mode = PluralityMode::FourBit;

    let generator_a = DeterministicRimGenerator::new(recipe.clone(), mode);
    let generator_b = DeterministicRimGenerator::new(recipe, mode);

    let preview_a = generator_a.preview(0, 128);
    let preview_b = generator_b.preview(0, 128);
    assert_eq!(preview_a, preview_b, "preview stream should be identical");

    let target_symbols: Vec<u16> = preview_a.iter().take(32).map(|event| event.symbol).collect();

    let fit_a = fit_first_future_hits(&generator_a, &target_symbols, 10_000);
    let fit_b = fit_first_future_hits(&generator_b, &target_symbols, 10_000);

    assert!(!fit_a.exhausted, "fit should succeed for preview-derived symbols");
    assert!(!fit_b.exhausted, "fit should succeed for preview-derived symbols");
    assert_eq!(fit_a.entries, fit_b.entries, "SRTM entries should be deterministic");
    assert_eq!(fit_a.summary, fit_b.summary, "SRTM summary should be deterministic");

    let artifacts_a = into_run_artifacts(&generator_a, target_symbols.clone(), fit_a);
    let artifacts_b = into_run_artifacts(&generator_b, target_symbols, fit_b);

    assert!(artifacts_a.report.exact_replay, "replay should be exact");
    assert!(artifacts_b.report.exact_replay, "replay should be exact");
    assert_eq!(
        artifacts_a.replayed_symbols,
        artifacts_b.replayed_symbols,
        "replayed symbols should match exactly",
    );
    assert_eq!(
        artifacts_a.report.first_mismatch_index,
        None,
        "deterministic replay should have no mismatch",
    );
}
