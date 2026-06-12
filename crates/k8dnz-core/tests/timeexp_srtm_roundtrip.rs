use k8dnz_core::timeexp::{
    fit_first_future_hits, into_run_artifacts, DeterministicRimGenerator, PluralityMode,
    PrimitiveRecipe,
};

#[test]
fn srtm_first_future_hit_roundtrip_replays_exactly() {
    let recipe = PrimitiveRecipe::stub();
    let mode = PluralityMode::TwoBit;
    let generator = DeterministicRimGenerator::new(recipe, mode);

    let target_symbols: Vec<u16> = generator
        .preview(5, 48)
        .into_iter()
        .map(|event| event.symbol)
        .collect();

    let fit = fit_first_future_hits(&generator, &target_symbols, 50_000);
    assert!(!fit.exhausted, "fit should succeed");
    assert_eq!(
        fit.entries.len(),
        target_symbols.len(),
        "every target symbol should get an entry",
    );

    if let Some(first) = fit.entries.first() {
        assert_eq!(
            first.delta, first.tick,
            "first delta should equal first tick by contract",
        );
    }

    for window in fit.entries.windows(2) {
        let prev = window[0];
        let next = window[1];
        assert!(
            next.tick > prev.tick,
            "ticks must be strictly increasing ({} !< {})",
            prev.tick,
            next.tick,
        );
        assert_eq!(
            next.delta,
            next.tick - prev.tick,
            "delta must equal tick difference",
        );
    }

    let artifacts = into_run_artifacts(&generator, target_symbols.clone(), fit);
    assert!(artifacts.report.exact_replay, "replay should be exact");
    assert_eq!(
        artifacts.replayed_symbols, target_symbols,
        "replayed symbols should match target symbols",
    );
    assert_eq!(
        artifacts.report.first_mismatch_index,
        None,
        "exact replay should not report a mismatch",
    );
}
