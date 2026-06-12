use crate::timeexp::generator::DeterministicRimGenerator;
use crate::timeexp::plurality::bytes_len_from_symbol_count;
use crate::timeexp::types::{RunArtifacts, RunReport, SrtmEntry, SrtmSummary};

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct SrtmFitResult {
    pub entries: Vec<SrtmEntry>,
    pub summary: SrtmSummary,
    pub exhausted: bool,
    pub max_ticks: u64,
}

pub fn fit_first_future_hits(
    generator: &DeterministicRimGenerator,
    target_symbols: &[u16],
    max_ticks: u64,
) -> SrtmFitResult {
    if target_symbols.is_empty() {
        return SrtmFitResult {
            entries: Vec::new(),
            summary: SrtmSummary::default(),
            exhausted: false,
            max_ticks,
        };
    }

    let mut entries = Vec::with_capacity(target_symbols.len());
    let mut search_tick = 0u64;
    let mut last_tick = None;

    for (symbol_index, target) in target_symbols.iter().copied().enumerate() {
        let mut matched = None;

        while search_tick < max_ticks {
            let candidate = generator.symbol_at_tick(search_tick);
            if candidate == target {
                let delta = match last_tick {
                    Some(prev) => search_tick.saturating_sub(prev),
                    None => search_tick,
                };

                matched = Some(SrtmEntry {
                    symbol_index,
                    symbol: target,
                    tick: search_tick,
                    delta,
                });

                last_tick = Some(search_tick);
                search_tick = search_tick.saturating_add(1);
                break;
            }

            search_tick = search_tick.saturating_add(1);
        }

        match matched {
            Some(entry) => entries.push(entry),
            None => {
                return SrtmFitResult {
                    summary: summarize_entries(&entries),
                    entries,
                    exhausted: true,
                    max_ticks,
                };
            }
        }
    }

    SrtmFitResult {
        summary: summarize_entries(&entries),
        entries,
        exhausted: false,
        max_ticks,
    }
}

pub fn replay_symbols(generator: &DeterministicRimGenerator, entries: &[SrtmEntry]) -> Vec<u16> {
    entries
        .iter()
        .map(|entry| generator.symbol_at_tick(entry.tick))
        .collect()
}

pub fn validate_entries(entries: &[SrtmEntry]) -> Result<(), String> {
    let mut expected_index = 0usize;
    let mut last_tick = None;

    for entry in entries {
        if entry.symbol_index != expected_index {
            return Err(format!(
                "non-sequential symbol_index: expected {} got {}",
                expected_index, entry.symbol_index
            ));
        }

        match last_tick {
            None => {
                if entry.delta != entry.tick {
                    return Err(format!(
                        "first entry delta {} does not equal first tick {}",
                        entry.delta, entry.tick
                    ));
                }
            }
            Some(prev_tick) => {
                if entry.tick <= prev_tick {
                    return Err(format!(
                        "non-increasing tick sequence: previous {} current {}",
                        prev_tick, entry.tick
                    ));
                }
                let expected_delta = entry.tick - prev_tick;
                if entry.delta != expected_delta {
                    return Err(format!(
                        "delta mismatch at symbol_index {}: expected {} got {}",
                        entry.symbol_index, expected_delta, entry.delta
                    ));
                }
            }
        }

        last_tick = Some(entry.tick);
        expected_index += 1;
    }

    Ok(())
}

pub fn into_run_artifacts(
    generator: &DeterministicRimGenerator,
    target_symbols: Vec<u16>,
    fit: SrtmFitResult,
) -> RunArtifacts {
    let replayed_symbols = replay_symbols(generator, &fit.entries);
    let first_mismatch_index = first_mismatch_index(&target_symbols, &replayed_symbols);
    let exact_length_match = replayed_symbols.len() == target_symbols.len();
    let input_bytes =
        bytes_len_from_symbol_count(target_symbols.len(), generator.mode()).unwrap_or(0);

    RunArtifacts {
        report: RunReport {
            recipe_id: generator.recipe().recipe_id.clone(),
            mode: generator.mode().to_string(),
            input_bytes,
            symbol_count: target_symbols.len(),
            max_ticks: fit.max_ticks,
            exact_replay: !fit.exhausted && exact_length_match && first_mismatch_index.is_none(),
            first_mismatch_index,
        },
        target_symbols,
        replayed_symbols,
        entries: fit.entries,
    }
}

pub fn summarize_entries(entries: &[SrtmEntry]) -> SrtmSummary {
    if entries.is_empty() {
        return SrtmSummary::default();
    }

    let mut deltas: Vec<u64> = entries.iter().map(|entry| entry.delta).collect();
    deltas.sort_unstable();

    let total: u128 = deltas.iter().map(|&value| value as u128).sum();
    let median_delta = if deltas.len() % 2 == 0 {
        let hi = deltas[deltas.len() / 2] as u128;
        let lo = deltas[deltas.len() / 2 - 1] as u128;
        ((lo + hi) / 2) as u64
    } else {
        deltas[deltas.len() / 2]
    };

    SrtmSummary {
        symbol_count: entries.len(),
        first_tick: entries.first().map(|entry| entry.tick),
        last_tick: entries.last().map(|entry| entry.tick),
        max_delta: *deltas.last().unwrap_or(&0),
        median_delta,
        mean_delta_floor: (total / deltas.len() as u128) as u64,
    }
}

fn first_mismatch_index(target_symbols: &[u16], replayed_symbols: &[u16]) -> Option<usize> {
    let common_len = target_symbols.len().min(replayed_symbols.len());

    for idx in 0..common_len {
        if target_symbols[idx] != replayed_symbols[idx] {
            return Some(idx);
        }
    }

    if target_symbols.len() != replayed_symbols.len() {
        return Some(common_len);
    }

    None
}