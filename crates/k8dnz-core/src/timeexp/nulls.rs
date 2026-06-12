use crate::timeexp::generator::DeterministicRimGenerator;
use crate::timeexp::types::SrtmEntry;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NullRun {
    pub start_tick: u64,
    pub end_tick: u64,
    pub len: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct NullAnalysis {
    pub null_symbol: Option<u16>,
    pub null_count: u64,
    pub non_null_count: u64,
    pub null_density_ppm: u64,
    pub runs: Vec<NullRun>,
    pub ticks_before_hits: Vec<u64>,
}

pub fn analyze_null_runs(
    generator: &DeterministicRimGenerator,
    entries: &[SrtmEntry],
    max_ticks: u64,
    null_symbol: Option<u16>,
) -> NullAnalysis {
    let Some(null_symbol) = null_symbol else {
        return NullAnalysis::default();
    };

    let mut runs = Vec::new();
    let mut null_count = 0u64;
    let mut non_null_count = 0u64;
    let mut current_start = None;

    for tick in 0..max_ticks {
        let symbol = generator.symbol_at_tick(tick);
        if symbol == null_symbol {
            null_count += 1;
            if current_start.is_none() {
                current_start = Some(tick);
            }
        } else {
            non_null_count += 1;
            if let Some(start) = current_start.take() {
                runs.push(NullRun {
                    start_tick: start,
                    end_tick: tick - 1,
                    len: tick - start,
                });
            }
        }
    }

    if let Some(start) = current_start.take() {
        runs.push(NullRun {
            start_tick: start,
            end_tick: max_ticks.saturating_sub(1),
            len: max_ticks.saturating_sub(start),
        });
    }

    let ticks_before_hits = entries
        .iter()
        .map(|entry| {
            let mut probe = entry.tick;
            let mut count = 0u64;
            while probe > 0 {
                probe -= 1;
                if generator.symbol_at_tick(probe) == null_symbol {
                    count += 1;
                } else {
                    break;
                }
            }
            count
        })
        .collect();

    let total = null_count + non_null_count;
    NullAnalysis {
        null_symbol: Some(null_symbol),
        null_count,
        non_null_count,
        null_density_ppm: if total == 0 { 0 } else { (null_count * 1_000_000) / total },
        runs,
        ticks_before_hits,
    }
}
