#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct NsgCandidate {
    pub family_name: String,
    pub law_bytes_estimate: usize,
    pub seed_bytes_estimate: usize,
    pub correction_bytes_estimate: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct NsgScore {
    pub total_bytes_estimate: usize,
    pub improves_on_raw: bool,
}

impl NsgCandidate {
    pub fn score_against_raw(&self, raw_bytes: usize) -> NsgScore {
        let total = self.law_bytes_estimate + self.seed_bytes_estimate + self.correction_bytes_estimate;
        NsgScore {
            total_bytes_estimate: total,
            improves_on_raw: total < raw_bytes,
        }
    }
}
