use anyhow::{anyhow, bail, Context, Result};
use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use zstd::stream::{decode_all, encode_all};

use super::plan::{bridge_object_kind_from_shape, compute_closure_shape_metrics};
use super::types::{
    BridgeObjectKind, LawProgramArtifact, OverridePathMode, ProductionArtifactSummary,
    ProductionBridgeSegment, ProductionChunkOverride, ProductionReplayArtifact,
    ProductionSelectedWindowMaterialization, ProductionWindowManifestRow, ProgramBridgeSegment,
    ProgramFile, ProgramOverride, ProgramSummary, ProgramWindow, ReplayConfig,
};

const ARTIFACT_MAGIC: &[u8; 4] = b"AKLP";
const ARTIFACT_VERSION: u8 = 7;
const PRODUCTION_ARTIFACT_MAGIC: &[u8; 4] = b"AKPP";
const LEGACY_PRODUCTION_ARTIFACT_VERSION_COMPACT: u8 = 4;
const LEGACY_PRODUCTION_ARTIFACT_VERSION_RETAINED: u8 = 5;
const PRODUCTION_ARTIFACT_VERSION_COMPACT: u8 = 6;
const PRODUCTION_ARTIFACT_VERSION_RETAINED: u8 = 7;
const PRODUCTION_ARTIFACT_VERSION: u8 = PRODUCTION_ARTIFACT_VERSION_RETAINED;


#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ArtifactByteLedger {
    pub(crate) header_bytes: usize,
    pub(crate) config_bytes: usize,
    pub(crate) summary_bytes: usize,
    pub(crate) files_bytes: usize,
    pub(crate) windows_bytes: usize,
    pub(crate) overrides_bytes: usize,
    pub(crate) bridge_segments_bytes: usize,
    pub(crate) total_bytes: usize,
}

impl ArtifactByteLedger {
    pub(crate) fn provenance_bytes(&self) -> usize {
        self.header_bytes
            .saturating_add(self.config_bytes)
            .saturating_add(self.summary_bytes)
            .saturating_add(self.files_bytes)
    }

    pub(crate) fn closure_table_bytes(&self) -> usize {
        self.windows_bytes
            .saturating_add(self.overrides_bytes)
            .saturating_add(self.bridge_segments_bytes)
    }
}

impl LawProgramArtifact {
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut w = BinWriter::default();
        w.bytes(ARTIFACT_MAGIC);
        w.u8(ARTIFACT_VERSION);

        self.config.encode(&mut w);
        self.summary.encode(&mut w);

        w.uvar(self.files.len() as u64);
        for row in &self.files {
            row.encode(&mut w);
        }

        w.uvar(self.windows.len() as u64);
        for row in &self.windows {
            row.encode(&mut w, ARTIFACT_VERSION);
        }

        w.uvar(self.overrides.len() as u64);
        for row in &self.overrides {
            row.encode(&mut w, ARTIFACT_VERSION);
        }

        let derived_bridge_segments;
        let bridge_segments_to_write: &[ProgramBridgeSegment] = if !self.bridge_segments.is_empty() {
            &self.bridge_segments
        } else if !self.overrides.is_empty() {
            derived_bridge_segments = derive_bridge_segments_from_overrides(&self.overrides);
            &derived_bridge_segments
        } else {
            &[]
        };

        w.uvar(bridge_segments_to_write.len() as u64);
        for row in bridge_segments_to_write {
            row.encode(&mut w, ARTIFACT_VERSION);
        }

        Ok(w.finish())
    }

    pub(crate) fn byte_ledger(&self) -> ArtifactByteLedger {
        let header_bytes = ARTIFACT_MAGIC.len().saturating_add(1);

        let mut config_w = BinWriter::default();
        self.config.encode(&mut config_w);
        let config_bytes = config_w.finish().len();

        let mut summary_w = BinWriter::default();
        self.summary.encode(&mut summary_w);
        let summary_bytes = summary_w.finish().len();

        let mut files_w = BinWriter::default();
        files_w.uvar(self.files.len() as u64);
        for row in &self.files {
            row.encode(&mut files_w);
        }
        let files_bytes = files_w.finish().len();

        let mut windows_w = BinWriter::default();
        windows_w.uvar(self.windows.len() as u64);
        for row in &self.windows {
            row.encode(&mut windows_w, ARTIFACT_VERSION);
        }
        let windows_bytes = windows_w.finish().len();

        let mut overrides_w = BinWriter::default();
        overrides_w.uvar(self.overrides.len() as u64);
        for row in &self.overrides {
            row.encode(&mut overrides_w, ARTIFACT_VERSION);
        }
        let overrides_bytes = overrides_w.finish().len();

        let derived_bridge_segments;
        let bridge_segments_to_write: &[ProgramBridgeSegment] = if !self.bridge_segments.is_empty() {
            &self.bridge_segments
        } else if !self.overrides.is_empty() {
            derived_bridge_segments = derive_bridge_segments_from_overrides(&self.overrides);
            &derived_bridge_segments
        } else {
            &[]
        };

        let mut bridge_w = BinWriter::default();
        bridge_w.uvar(bridge_segments_to_write.len() as u64);
        for row in bridge_segments_to_write {
            row.encode(&mut bridge_w, ARTIFACT_VERSION);
        }
        let bridge_segments_bytes = bridge_w.finish().len();

        ArtifactByteLedger {
            header_bytes,
            config_bytes,
            summary_bytes,
            files_bytes,
            windows_bytes,
            overrides_bytes,
            bridge_segments_bytes,
            total_bytes: header_bytes
                .saturating_add(config_bytes)
                .saturating_add(summary_bytes)
                .saturating_add(files_bytes)
                .saturating_add(windows_bytes)
                .saturating_add(overrides_bytes)
                .saturating_add(bridge_segments_bytes),
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);

        let magic = r.fixed_bytes(4)?;
        if magic.as_slice() != ARTIFACT_MAGIC {
            bail!("bad artifact magic");
        }

        let version = r.u8()?;
        if version < 1 || version > ARTIFACT_VERSION {
            bail!("unsupported artifact version {}", version);
        }

        let config = ReplayConfig::decode(&mut r, version)?;
        let inputs_by_index: Vec<String> = config.inputs.clone();
        let summary = ProgramSummary::decode(&mut r, version)?;

        let file_len = r.uvar()? as usize;
        let mut files = Vec::with_capacity(file_len);
        for _ in 0..file_len {
            files.push(ProgramFile::decode(&mut r, version)?);
        }

        let window_len = r.uvar()? as usize;
        let mut windows = Vec::with_capacity(window_len);
        for _ in 0..window_len {
            windows.push(ProgramWindow::decode(&mut r, version, &inputs_by_index)?);
        }

        let override_len = r.uvar()? as usize;
        let mut overrides = Vec::with_capacity(override_len);
        for _ in 0..override_len {
            overrides.push(ProgramOverride::decode(&mut r, version, &inputs_by_index)?);
        }

        let mut bridge_segments = if version >= 3 {
            let bridge_len = r.uvar()? as usize;
            let mut rows = Vec::with_capacity(bridge_len);
            for _ in 0..bridge_len {
                rows.push(ProgramBridgeSegment::decode(&mut r, version, &inputs_by_index)?);
            }
            rows
        } else {
            Vec::new()
        };

        if !r.is_eof() {
            bail!("trailing bytes after artifact decode");
        }

        if bridge_segments.is_empty() && !overrides.is_empty() {
            bridge_segments = derive_bridge_segments_from_overrides(&overrides);
        }

        let mut artifact = Self {
            config,
            summary,
            files,
            windows,
            overrides,
            bridge_segments,
        };

        if version < 2 {
            hydrate_closure_metrics(&mut artifact);
        } else if artifact.bridge_segments.is_empty() && !artifact.overrides.is_empty() {
            artifact.bridge_segments = derive_bridge_segments_from_overrides(&artifact.overrides);
        }

        if version < 7 {
            hydrate_bridge_object_metadata(&mut artifact);
        } else {
            backfill_bridge_object_metadata_if_missing(&mut artifact);
        }

        Ok(artifact)
    }
}



#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ProductionArtifactByteLedger {
    pub(crate) header_bytes: usize,
    pub(crate) config_bytes: usize,
    pub(crate) summary_bytes: usize,
    pub(crate) window_manifest_bytes: usize,
    pub(crate) selected_window_materialization_bytes: usize,
    pub(crate) compact_selected_window_materialization_zstd_bytes: usize,
    pub(crate) chunk_override_bytes: usize,
    pub(crate) bridge_segment_bytes: usize,
    pub(crate) total_bytes: usize,
}

impl ProductionArtifactByteLedger {
    pub(crate) fn control_bytes(&self) -> usize {
        self.header_bytes
            .saturating_add(self.config_bytes)
            .saturating_add(self.summary_bytes)
    }

    pub(crate) fn override_bytes(&self) -> usize {
        self.window_manifest_bytes
            .saturating_add(self.selected_window_materialization_bytes)
            .saturating_add(self.compact_selected_window_materialization_zstd_bytes)
            .saturating_add(self.chunk_override_bytes)
            .saturating_add(self.bridge_segment_bytes)
    }
}

impl ProductionReplayArtifact {
    pub(crate) fn encode_compact_selected_window_materialization_zstd(
        rows: &[ProductionSelectedWindowMaterialization],
    ) -> Result<Vec<u8>> {
        let total_len = rows
            .iter()
            .map(|row| row.materialized_bytes.len())
            .sum::<usize>();
        let mut raw = Vec::<u8>::with_capacity(total_len);
        for row in rows {
            raw.extend_from_slice(&row.materialized_bytes);
        }
        encode_all(Cursor::new(raw), 19)
            .context("zstd encode compact selected window materialization")
    }

    pub(crate) fn decode_compact_selected_window_materialization_zstd(
        &self,
    ) -> Result<Vec<ProductionSelectedWindowMaterialization>> {
        if self.compact_selected_window_materialization_zstd.is_empty() {
            return Ok(Vec::new());
        }

        let raw = decode_all(Cursor::new(
            &self.compact_selected_window_materialization_zstd,
        ))
        .context("zstd decode compact selected window materialization")?;

        let ordered_manifest = self.ordered_window_manifest();
        let expected_total_len = ordered_manifest
            .iter()
            .map(|row| row.span_bytes)
            .sum::<usize>();

        if raw.len() == expected_total_len {
            let mut rows = Vec::with_capacity(ordered_manifest.len());
            let mut offset = 0usize;
            for manifest_row in ordered_manifest {
                let end = offset.saturating_add(manifest_row.span_bytes);
                let materialized_bytes = raw
                    .get(offset..end)
                    .ok_or_else(|| anyhow::anyhow!("compact selected window materialization shorter than manifest"))?
                    .to_vec();
                rows.push(ProductionSelectedWindowMaterialization {
                    input_index: manifest_row.input_index,
                    window_idx: manifest_row.window_idx,
                    target_ordinal: manifest_row.target_ordinal,
                    materialized_bytes,
                });
                offset = end;
            }
            return Ok(rows);
        }

        let mut r = BinReader::new(&raw);
        let len = r.uvar()? as usize;
        let mut rows = Vec::with_capacity(len);
        for _ in 0..len {
            rows.push(ProductionSelectedWindowMaterialization::decode(&mut r)?);
        }
        if !r.is_eof() {
            bail!("trailing bytes after compact selected window materialization decode");
        }
        rows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
        Ok(rows)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut w = BinWriter::default();
        w.bytes(PRODUCTION_ARTIFACT_MAGIC);

        let is_compact_shipping = self.selected_window_materialization.is_empty();
        let production_version = if is_compact_shipping {
            PRODUCTION_ARTIFACT_VERSION_COMPACT
        } else {
            PRODUCTION_ARTIFACT_VERSION_RETAINED
        };
        w.u8(production_version);

        self.config.encode(&mut w);
        self.summary.encode(&mut w);

        w.uvar(self.window_manifest.len() as u64);
        for row in &self.window_manifest {
            row.encode(&mut w);
        }

        if production_version >= PRODUCTION_ARTIFACT_VERSION_RETAINED {
            w.uvar(self.selected_window_materialization.len() as u64);
            for row in &self.selected_window_materialization {
                row.encode(&mut w);
            }
        }

        if production_version >= PRODUCTION_ARTIFACT_VERSION_COMPACT {
            w.uvar(self.compact_selected_window_materialization_zstd.len() as u64);
            w.bytes(&self.compact_selected_window_materialization_zstd);
        }

        let encoded_chunk_overrides: &[ProductionChunkOverride] = if is_compact_shipping {
            &[]
        } else {
            &self.chunk_overrides
        };
        w.uvar(encoded_chunk_overrides.len() as u64);
        for row in encoded_chunk_overrides {
            row.encode(&mut w);
        }

        let encoded_bridge_segments: &[ProductionBridgeSegment] = if is_compact_shipping {
            &[]
        } else {
            &self.bridge_segments
        };
        w.uvar(encoded_bridge_segments.len() as u64);
        for row in encoded_bridge_segments {
            row.encode(&mut w);
        }

        Ok(w.finish())
    }

    pub(crate) fn byte_ledger(&self) -> ProductionArtifactByteLedger {
        let header_bytes = PRODUCTION_ARTIFACT_MAGIC.len().saturating_add(1);

        let mut config_w = BinWriter::default();
        self.config.encode(&mut config_w);
        let config_bytes = config_w.finish().len();

        let mut summary_w = BinWriter::default();
        self.summary.encode(&mut summary_w);
        let summary_bytes = summary_w.finish().len();

        let mut window_manifest_w = BinWriter::default();
        window_manifest_w.uvar(self.window_manifest.len() as u64);
        for row in &self.window_manifest {
            row.encode(&mut window_manifest_w);
        }
        let window_manifest_bytes = window_manifest_w.finish().len();

        let selected_window_materialization_bytes = if self.selected_window_materialization.is_empty() {
            0
        } else {
            let mut selected_window_materialization_w = BinWriter::default();
            selected_window_materialization_w.uvar(self.selected_window_materialization.len() as u64);
            for row in &self.selected_window_materialization {
                row.encode(&mut selected_window_materialization_w);
            }
            selected_window_materialization_w.finish().len()
        };

        let compact_selected_window_materialization_zstd_bytes =
            if self.compact_selected_window_materialization_zstd.is_empty() {
                0
            } else {
                varint_len(self.compact_selected_window_materialization_zstd.len() as u64)
                    .saturating_add(self.compact_selected_window_materialization_zstd.len())
            };

        let is_compact_shipping = self.selected_window_materialization.is_empty();

        let mut chunk_override_w = BinWriter::default();
        if is_compact_shipping {
            chunk_override_w.uvar(0);
        } else {
            chunk_override_w.uvar(self.chunk_overrides.len() as u64);
            for row in &self.chunk_overrides {
                row.encode(&mut chunk_override_w);
            }
        }
        let chunk_override_bytes = chunk_override_w.finish().len();

        let mut bridge_segment_w = BinWriter::default();
        if is_compact_shipping {
            bridge_segment_w.uvar(0);
        } else {
            bridge_segment_w.uvar(self.bridge_segments.len() as u64);
            for row in &self.bridge_segments {
                row.encode(&mut bridge_segment_w);
            }
        }
        let bridge_segment_bytes = bridge_segment_w.finish().len();

        ProductionArtifactByteLedger {
            header_bytes,
            config_bytes,
            summary_bytes,
            window_manifest_bytes,
            selected_window_materialization_bytes,
            compact_selected_window_materialization_zstd_bytes,
            chunk_override_bytes,
            bridge_segment_bytes,
            total_bytes: header_bytes
                .saturating_add(config_bytes)
                .saturating_add(summary_bytes)
                .saturating_add(window_manifest_bytes)
                .saturating_add(selected_window_materialization_bytes)
                .saturating_add(compact_selected_window_materialization_zstd_bytes)
                .saturating_add(chunk_override_bytes)
                .saturating_add(bridge_segment_bytes),
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = BinReader::new(bytes);

        let magic = r.fixed_bytes(4)?;
        if magic.as_slice() != PRODUCTION_ARTIFACT_MAGIC {
            bail!("bad production artifact magic");
        }

        let version = r.u8()?;
        if !(1..=PRODUCTION_ARTIFACT_VERSION).contains(&version) {
            bail!("unsupported production artifact version {}", version);
        }

        let config = ReplayConfig::decode(&mut r, ARTIFACT_VERSION)?;
        let summary = ProductionArtifactSummary::decode(&mut r)?;

        let window_manifest = if version >= 2 {
            let window_manifest_len = r.uvar()? as usize;
            let mut rows = Vec::with_capacity(window_manifest_len);
            for _ in 0..window_manifest_len {
                rows.push(ProductionWindowManifestRow::decode(&mut r)?);
            }
            rows
        } else {
            Vec::new()
        };

        let selected_window_materialization = if version >= PRODUCTION_ARTIFACT_VERSION_RETAINED || version == LEGACY_PRODUCTION_ARTIFACT_VERSION_RETAINED {
            let materialization_len = r.uvar()? as usize;
            let mut rows = Vec::with_capacity(materialization_len);
            for _ in 0..materialization_len {
                rows.push(ProductionSelectedWindowMaterialization::decode(&mut r)?);
            }
            rows
        } else {
            Vec::new()
        };

        let compact_selected_window_materialization_zstd =
            if version >= PRODUCTION_ARTIFACT_VERSION_COMPACT || version == LEGACY_PRODUCTION_ARTIFACT_VERSION_COMPACT || version == LEGACY_PRODUCTION_ARTIFACT_VERSION_RETAINED {
                let len = r.uvar()? as usize;
                r.fixed_bytes(len)?
            } else {
                Vec::new()
            };

        let chunk_override_len = r.uvar()? as usize;
        let mut chunk_overrides = Vec::with_capacity(chunk_override_len);
        for _ in 0..chunk_override_len {
            chunk_overrides.push(ProductionChunkOverride::decode(&mut r)?);
        }

        let bridge_segment_len = r.uvar()? as usize;
        let mut bridge_segments = Vec::with_capacity(bridge_segment_len);
        for _ in 0..bridge_segment_len {
            bridge_segments.push(ProductionBridgeSegment::decode(&mut r)?);
        }

        if !r.is_eof() {
            bail!("trailing bytes after production artifact decode");
        }

        if chunk_overrides.is_empty() && selected_window_materialization.is_empty() {
            chunk_overrides = derive_production_chunk_overrides_from_manifest(
                &window_manifest,
                summary.default_local_chunk_bytes,
            );
        }
        if bridge_segments.is_empty() && selected_window_materialization.is_empty() {
            bridge_segments = derive_production_bridge_segments_from_manifest(
                &window_manifest,
                summary.default_local_chunk_bytes,
            );
        }

        Ok(Self {
            config,
            summary,
            window_manifest,
            selected_window_materialization,
            compact_selected_window_materialization_zstd,
            chunk_overrides,
            bridge_segments,
        })
    }
}


fn derive_production_chunk_overrides_from_manifest(
    window_manifest: &[ProductionWindowManifestRow],
    default_local_chunk_bytes: usize,
) -> Vec<ProductionChunkOverride> {
    let mut out = window_manifest
        .iter()
        .filter(|row| row.selected_chunk_bytes != default_local_chunk_bytes)
        .map(|row| ProductionChunkOverride {
            input_index: row.input_index,
            target_ordinal: row.target_ordinal,
            selected_chunk_bytes: row.selected_chunk_bytes,
        })
        .collect::<Vec<_>>();
    out.sort_by_key(|row| (row.input_index, row.target_ordinal));
    out.dedup_by_key(|row| (row.input_index, row.target_ordinal));
    out
}

fn derive_production_bridge_segments_from_manifest(
    window_manifest: &[ProductionWindowManifestRow],
    default_local_chunk_bytes: usize,
) -> Vec<ProductionBridgeSegment> {
    let mut grouped = BTreeMap::<usize, Vec<&ProductionWindowManifestRow>>::new();
    for row in window_manifest {
        if row.selected_chunk_bytes != default_local_chunk_bytes {
            grouped.entry(row.input_index).or_default().push(row);
        }
    }

    let mut out = Vec::<ProductionBridgeSegment>::new();
    for (input_index, mut rows) in grouped {
        rows.sort_by_key(|row| (row.target_ordinal, row.window_idx));
        let ordinals = rows.iter().map(|row| row.target_ordinal).collect::<Vec<_>>();
        let runs = ordinal_runs(&ordinals);
        let mut cursor = 0usize;

        for (segment_idx, (_start, run_len)) in runs.into_iter().enumerate() {
            let chunk = &rows[cursor..cursor + run_len];
            let first = chunk.first().expect("bridge segment should have first row");
            let last = chunk.last().expect("bridge segment should have last row");
            out.push(ProductionBridgeSegment {
                input_index,
                segment_idx,
                start_target_ordinal: first.target_ordinal,
                end_target_ordinal: last.target_ordinal,
                window_count: chunk.len(),
            });
            cursor += run_len;
        }
    }

    out.sort_by_key(|row| (
        row.input_index,
        row.start_target_ordinal,
        row.end_target_ordinal,
        row.segment_idx,
    ));
    out
}

#[derive(Default)]
struct BinWriter {
    buf: Vec<u8>,
}

impl BinWriter {
    fn finish(self) -> Vec<u8> {
        self.buf
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    fn bool(&mut self, v: bool) {
        self.u8(if v { 1 } else { 0 });
    }

    fn uvar(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.buf.push(((v as u8) & 0x7F) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }

    fn ivar(&mut self, v: i64) {
        let zigzag = ((v << 1) ^ (v >> 63)) as u64;
        self.uvar(zigzag);
    }

    fn string(&mut self, s: &str) {
        self.uvar(s.len() as u64);
        self.bytes(s.as_bytes());
    }

    fn opt_u64(&mut self, v: Option<u64>) {
        match v {
            Some(v) => {
                self.bool(true);
                self.uvar(v);
            }
            None => self.bool(false),
        }
    }

    fn opt_string(&mut self, v: &Option<String>) {
        match v {
            Some(v) => {
                self.bool(true);
                self.string(v);
            }
            None => self.bool(false),
        }
    }
}

fn varint_len(mut v: u64) -> usize {
    let mut len = 1usize;
    while v >= 0x80 {
        len += 1;
        v >>= 7;
    }
    len
}

struct BinReader<'a> {
    cur: Cursor<&'a [u8]>,
}

impl<'a> BinReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            cur: Cursor::new(bytes),
        }
    }

    fn is_eof(&self) -> bool {
        self.cur.position() as usize == self.cur.get_ref().len()
    }

    fn u8(&mut self) -> Result<u8> {
        let mut b = [0u8; 1];
        self.cur.read_exact(&mut b).context("read u8")?;
        Ok(b[0])
    }

    fn bool(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            v => bail!("invalid bool byte {}", v),
        }
    }

    fn uvar(&mut self) -> Result<u64> {
        let mut shift = 0u32;
        let mut out = 0u64;

        loop {
            let b = self.u8()?;
            out |= ((b & 0x7F) as u64) << shift;
            if (b & 0x80) == 0 {
                return Ok(out);
            }
            shift += 7;
            if shift >= 64 {
                bail!("uvar too large");
            }
        }
    }

    fn ivar(&mut self) -> Result<i64> {
        let u = self.uvar()?;
        Ok(((u >> 1) as i64) ^ (-((u & 1) as i64)))
    }

    fn fixed_bytes(&mut self, len: usize) -> Result<Vec<u8>> {
        let mut out = vec![0u8; len];
        self.cur
            .read_exact(&mut out)
            .with_context(|| format!("read {} bytes", len))?;
        Ok(out)
    }

    fn string(&mut self) -> Result<String> {
        let len = self.uvar()? as usize;
        let bytes = self.fixed_bytes(len)?;
        String::from_utf8(bytes).context("decode utf8 string")
    }

    fn opt_u64(&mut self) -> Result<Option<u64>> {
        if self.bool()? {
            Ok(Some(self.uvar()?))
        } else {
            Ok(None)
        }
    }

    fn opt_string(&mut self) -> Result<Option<String>> {
        if self.bool()? {
            Ok(Some(self.string()?))
        } else {
            Ok(None)
        }
    }
}

impl ReplayConfig {
    fn encode(&self, w: &mut BinWriter) {
        w.string(&self.recipe);
        w.uvar(self.inputs.len() as u64);
        for s in &self.inputs {
            w.string(s);
        }
        w.uvar(self.max_ticks);
        w.uvar(self.window_bytes as u64);
        w.uvar(self.step_bytes as u64);
        w.uvar(self.max_windows as u64);
        w.uvar(self.seed_from);
        w.uvar(self.seed_count);
        w.uvar(self.seed_step);
        w.uvar(self.recipe_seed);
        w.string(&self.chunk_sweep);
        w.string(&self.chunk_search_objective);
        w.uvar(self.chunk_raw_slack);
        w.uvar(self.map_max_depth as u64);
        w.uvar(self.map_depth_shift as u64);
        w.string(&self.boundary_band_sweep);
        w.uvar(self.boundary_delta as u64);
        w.string(&self.field_margin_sweep);
        w.uvar(self.newline_margin_add);
        w.uvar(self.space_to_newline_margin_add);
        w.uvar(self.newline_share_ppm_min as u64);
        w.uvar(self.newline_override_budget as u64);
        w.string(&self.newline_demote_margin_sweep);
        w.uvar(self.newline_demote_keep_ppm_min as u64);
        w.uvar(self.newline_demote_keep_min as u64);
        w.bool(self.newline_only_from_spacelike);
        w.uvar(self.merge_gap_bytes as u64);
        w.bool(self.allow_overlap_scout);
        w.opt_u64(self.freeze_boundary_band.map(|v| v as u64));
        w.opt_u64(self.freeze_field_margin);
        w.opt_u64(self.freeze_newline_demote_margin);
        w.string(&self.local_chunk_sweep);
        w.opt_string(&self.local_chunk_search_objective);
        w.opt_u64(self.local_chunk_raw_slack);
        w.opt_u64(self.default_local_chunk_bytes_arg.map(|v| v as u64));
        w.bool(self.tune_default_body);
        w.opt_string(&self.default_body_chunk_sweep);
        w.string(&self.body_select_objective);
        w.bool(self.emit_body_scoreboard);
        w.bool(self.skip_compare_surfaces);
        w.bool(self.closure_bridge_first);
        w.uvar(self.min_override_gain_exact as u64);
        w.uvar(self.exact_subset_limit as u64);
        w.opt_string(&self.global_law_id_arg);
    }

    fn decode(r: &mut BinReader<'_>, version: u8) -> Result<Self> {
        let recipe = r.string()?;
        let inputs_len = r.uvar()? as usize;
        let mut inputs = Vec::with_capacity(inputs_len);
        for _ in 0..inputs_len {
            inputs.push(r.string()?);
        }

        Ok(Self {
            recipe,
            inputs,
            max_ticks: r.uvar()?,
            window_bytes: r.uvar()? as usize,
            step_bytes: r.uvar()? as usize,
            max_windows: r.uvar()? as usize,
            seed_from: r.uvar()?,
            seed_count: r.uvar()?,
            seed_step: r.uvar()?,
            recipe_seed: r.uvar()?,
            chunk_sweep: r.string()?,
            chunk_search_objective: r.string()?,
            chunk_raw_slack: r.uvar()?,
            map_max_depth: r.uvar()? as u8,
            map_depth_shift: r.uvar()? as u8,
            boundary_band_sweep: r.string()?,
            boundary_delta: r.uvar()? as usize,
            field_margin_sweep: r.string()?,
            newline_margin_add: r.uvar()?,
            space_to_newline_margin_add: r.uvar()?,
            newline_share_ppm_min: r.uvar()? as u32,
            newline_override_budget: r.uvar()? as usize,
            newline_demote_margin_sweep: r.string()?,
            newline_demote_keep_ppm_min: r.uvar()? as u32,
            newline_demote_keep_min: r.uvar()? as usize,
            newline_only_from_spacelike: r.bool()?,
            merge_gap_bytes: r.uvar()? as usize,
            allow_overlap_scout: r.bool()?,
            freeze_boundary_band: r.opt_u64()?.map(|v| v as usize),
            freeze_field_margin: r.opt_u64()?,
            freeze_newline_demote_margin: r.opt_u64()?,
            local_chunk_sweep: r.string()?,
            local_chunk_search_objective: r.opt_string()?,
            local_chunk_raw_slack: r.opt_u64()?,
            default_local_chunk_bytes_arg: r.opt_u64()?.map(|v| v as usize),
            tune_default_body: r.bool()?,
            default_body_chunk_sweep: r.opt_string()?,
            body_select_objective: r.string()?,
            emit_body_scoreboard: r.bool()?,
            skip_compare_surfaces: if version >= 4 { r.bool()? } else { false },
            closure_bridge_first: if version >= 4 { r.bool()? } else { false },
            min_override_gain_exact: r.uvar()? as usize,
            exact_subset_limit: r.uvar()? as usize,
            global_law_id_arg: r.opt_string()?,
        })
    }
}

impl ProgramSummary {
    fn encode(&self, w: &mut BinWriter) {
        w.string(&self.recipe);
        w.uvar(self.file_count as u64);
        w.uvar(self.honest_file_count as u64);
        w.uvar(self.union_law_count as u64);
        w.string(&self.target_global_law_id);
        w.uvar(self.target_global_law_path_hits as u64);
        w.uvar(self.target_global_law_file_count as u64);
        w.uvar(self.target_global_law_total_window_count as u64);
        w.uvar(self.target_global_law_total_segment_count as u64);
        w.uvar(self.target_global_law_total_covered_bytes as u64);
        w.string(&self.target_global_law_dominant_knob_signature);
        w.uvar(self.eval_boundary_band as u64);
        w.uvar(self.eval_field_margin);
        w.uvar(self.eval_newline_demote_margin);
        w.string(&self.eval_chunk_search_objective);
        w.uvar(self.eval_chunk_raw_slack);
        w.string(&self.eval_chunk_candidates);
        w.uvar(self.eval_chunk_candidate_count as u64);
        w.uvar(self.default_local_chunk_bytes as u64);
        w.uvar(self.default_local_chunk_window_wins as u64);
        w.ivar(self.searched_total_piecewise_payload_exact);
        w.ivar(self.projected_default_total_piecewise_payload_exact);
        w.ivar(self.delta_default_total_piecewise_payload_exact);
        w.ivar(self.projected_unpriced_best_mix_total_piecewise_payload_exact);
        w.ivar(self.delta_unpriced_best_mix_total_piecewise_payload_exact);
        w.ivar(self.selected_total_piecewise_payload_exact);
        w.ivar(self.delta_selected_total_piecewise_payload_exact);
        w.uvar(self.target_window_count as u64);
        w.uvar(self.searched_target_window_payload_exact as u64);
        w.uvar(self.default_target_window_payload_exact as u64);
        w.uvar(self.best_mix_target_window_payload_exact as u64);
        w.uvar(self.selected_target_window_payload_exact as u64);
        w.ivar(self.delta_selected_target_window_payload_exact);
        w.string(&self.override_path_mode);
        w.uvar(self.override_path_bytes_exact as u64);
        w.uvar(self.selected_override_window_count as u64);
        w.string(&self.bridge_object_kind);
        w.uvar(self.bridge_object_count as u64);
        w.uvar(self.bridge_object_window_count as u64);
        w.string(&self.bridge_object_path_mode);
        w.uvar(self.bridge_object_path_bytes_exact as u64);
        w.uvar(self.improved_target_window_count as u64);
        w.uvar(self.equal_target_window_count as u64);
        w.uvar(self.worsened_target_window_count as u64);
        w.uvar(self.closure_override_count as u64);
        w.uvar(self.closure_override_run_count as u64);
        w.uvar(self.closure_max_override_run_length as u64);
        w.uvar(self.closure_untouched_window_count as u64);
        w.uvar(self.closure_override_density_ppm as u64);
        w.uvar(self.closure_untouched_window_pct_ppm as u64);
        w.uvar(self.closure_mode_penalty_exact as u64);
        w.uvar(self.closure_penalty_exact as u64);
        w.ivar(self.closure_total_exact);
        w.string(&self.artifact_selection_kind);
        w.string(&self.artifact_selection_reason);
        w.bool(self.artifact_selection_used_bridge_comparator);
        w.bool(self.artifact_selection_bridge_tie_codec_improved);
        w.uvar(self.artifact_selection_baseline_chunk_bytes as u64);
        w.opt_u64(self.artifact_selection_overlay_chunk_bytes.map(|v| v as u64));
    }

    fn decode(r: &mut BinReader<'_>, version: u8) -> Result<Self> {
        let mut out = Self {
            recipe: r.string()?,
            file_count: r.uvar()? as usize,
            honest_file_count: r.uvar()? as usize,
            union_law_count: r.uvar()? as usize,
            target_global_law_id: r.string()?,
            target_global_law_path_hits: r.uvar()? as usize,
            target_global_law_file_count: r.uvar()? as usize,
            target_global_law_total_window_count: r.uvar()? as usize,
            target_global_law_total_segment_count: r.uvar()? as usize,
            target_global_law_total_covered_bytes: r.uvar()? as usize,
            target_global_law_dominant_knob_signature: r.string()?,
            eval_boundary_band: r.uvar()? as usize,
            eval_field_margin: r.uvar()?,
            eval_newline_demote_margin: r.uvar()?,
            eval_chunk_search_objective: r.string()?,
            eval_chunk_raw_slack: r.uvar()?,
            eval_chunk_candidates: r.string()?,
            eval_chunk_candidate_count: r.uvar()? as usize,
            default_local_chunk_bytes: r.uvar()? as usize,
            default_local_chunk_window_wins: r.uvar()? as usize,
            searched_total_piecewise_payload_exact: r.ivar()?,
            projected_default_total_piecewise_payload_exact: r.ivar()?,
            delta_default_total_piecewise_payload_exact: r.ivar()?,
            projected_unpriced_best_mix_total_piecewise_payload_exact: r.ivar()?,
            delta_unpriced_best_mix_total_piecewise_payload_exact: r.ivar()?,
            selected_total_piecewise_payload_exact: r.ivar()?,
            delta_selected_total_piecewise_payload_exact: r.ivar()?,
            target_window_count: r.uvar()? as usize,
            searched_target_window_payload_exact: r.uvar()? as usize,
            default_target_window_payload_exact: r.uvar()? as usize,
            best_mix_target_window_payload_exact: r.uvar()? as usize,
            selected_target_window_payload_exact: r.uvar()? as usize,
            delta_selected_target_window_payload_exact: r.ivar()?,
            override_path_mode: r.string()?,
            override_path_bytes_exact: r.uvar()? as usize,
            selected_override_window_count: r.uvar()? as usize,
            bridge_object_kind: "none".to_string(),
            bridge_object_count: 0,
            bridge_object_window_count: 0,
            bridge_object_path_mode: "none".to_string(),
            bridge_object_path_bytes_exact: 0,
            improved_target_window_count: 0,
            equal_target_window_count: 0,
            worsened_target_window_count: 0,
            closure_override_count: 0,
            closure_override_run_count: 0,
            closure_max_override_run_length: 0,
            closure_untouched_window_count: 0,
            closure_override_density_ppm: 0,
            closure_untouched_window_pct_ppm: 0,
            closure_mode_penalty_exact: 0,
            closure_penalty_exact: 0,
            closure_total_exact: 0,
            artifact_selection_kind: "baseline".to_string(),
            artifact_selection_reason:
                "baseline finalist selected before anchored overlay".to_string(),
            artifact_selection_used_bridge_comparator: false,
            artifact_selection_bridge_tie_codec_improved: false,
            artifact_selection_baseline_chunk_bytes: 0,
            artifact_selection_overlay_chunk_bytes: None,
        };

        if version >= 7 {
            out.bridge_object_kind = r.string()?;
            out.bridge_object_count = r.uvar()? as usize;
            out.bridge_object_window_count = r.uvar()? as usize;
            out.bridge_object_path_mode = r.string()?;
            out.bridge_object_path_bytes_exact = r.uvar()? as usize;
        }

        out.improved_target_window_count = r.uvar()? as usize;
        out.equal_target_window_count = r.uvar()? as usize;
        out.worsened_target_window_count = r.uvar()? as usize;

        if version >= 2 {
            out.closure_override_count = r.uvar()? as usize;
            out.closure_override_run_count = r.uvar()? as usize;
            out.closure_max_override_run_length = r.uvar()? as usize;
            out.closure_untouched_window_count = r.uvar()? as usize;
            out.closure_override_density_ppm = r.uvar()? as u32;
            out.closure_untouched_window_pct_ppm = r.uvar()? as u32;
            out.closure_mode_penalty_exact = r.uvar()? as usize;
            out.closure_penalty_exact = r.uvar()? as usize;
            out.closure_total_exact = r.ivar()?;
        }

        if version >= 5 {
            out.artifact_selection_kind = r.string()?;
            out.artifact_selection_reason = r.string()?;
            out.artifact_selection_used_bridge_comparator = r.bool()?;
            out.artifact_selection_bridge_tie_codec_improved = r.bool()?;
            out.artifact_selection_baseline_chunk_bytes = r.uvar()? as usize;
            out.artifact_selection_overlay_chunk_bytes = r.opt_u64()?.map(|v| v as usize);
        } else {
            out.artifact_selection_kind = "baseline".to_string();
            out.artifact_selection_reason =
                "baseline finalist selected before anchored overlay".to_string();
            out.artifact_selection_used_bridge_comparator = false;
            out.artifact_selection_bridge_tie_codec_improved = false;
            out.artifact_selection_baseline_chunk_bytes = out.default_local_chunk_bytes;
            out.artifact_selection_overlay_chunk_bytes = None;
        }

        Ok(out)
    }
}


impl ProductionArtifactSummary {
    fn encode(&self, w: &mut BinWriter) {
        w.string(&self.target_global_law_id);
        w.uvar(self.default_local_chunk_bytes as u64);
        w.uvar(self.target_window_count as u64);
        w.string(&self.override_path_mode);
        w.uvar(self.override_path_bytes_exact as u64);
        w.uvar(self.selected_override_window_count as u64);
        w.string(&self.bridge_object_kind);
        w.uvar(self.bridge_object_count as u64);
        w.uvar(self.bridge_object_window_count as u64);
        w.string(&self.bridge_object_path_mode);
        w.uvar(self.bridge_object_path_bytes_exact as u64);
    }

    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        Ok(Self {
            target_global_law_id: r.string()?,
            default_local_chunk_bytes: r.uvar()? as usize,
            target_window_count: r.uvar()? as usize,
            override_path_mode: r.string()?,
            override_path_bytes_exact: r.uvar()? as usize,
            selected_override_window_count: r.uvar()? as usize,
            bridge_object_kind: r.string()?,
            bridge_object_count: r.uvar()? as usize,
            bridge_object_window_count: r.uvar()? as usize,
            bridge_object_path_mode: r.string()?,
            bridge_object_path_bytes_exact: r.uvar()? as usize,
        })
    }
}

impl ProductionWindowManifestRow {
    fn encode(&self, w: &mut BinWriter) {
        w.uvar(self.input_index as u64);
        w.uvar(self.window_idx as u64);
        w.uvar(self.target_ordinal as u64);
        w.uvar(self.start as u64);
        w.uvar(self.end as u64);
        w.uvar(self.span_bytes as u64);
        w.uvar(self.selected_chunk_bytes as u64);
    }

    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        Ok(Self {
            input_index: r.uvar()? as usize,
            window_idx: r.uvar()? as usize,
            target_ordinal: r.uvar()? as usize,
            start: r.uvar()? as usize,
            end: r.uvar()? as usize,
            span_bytes: r.uvar()? as usize,
            selected_chunk_bytes: r.uvar()? as usize,
        })
    }
}

impl ProductionSelectedWindowMaterialization {
    fn encode(&self, w: &mut BinWriter) {
        w.uvar(self.input_index as u64);
        w.uvar(self.window_idx as u64);
        w.uvar(self.target_ordinal as u64);
        w.uvar(self.materialized_bytes.len() as u64);
        w.bytes(&self.materialized_bytes);
    }

    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        let input_index = r.uvar()? as usize;
        let window_idx = r.uvar()? as usize;
        let target_ordinal = r.uvar()? as usize;
        let len = r.uvar()? as usize;
        let materialized_bytes = r.fixed_bytes(len)?;
        Ok(Self {
            input_index,
            window_idx,
            target_ordinal,
            materialized_bytes,
        })
    }
}

impl ProductionChunkOverride {
    fn encode(&self, w: &mut BinWriter) {
        w.uvar(self.input_index as u64);
        w.uvar(self.target_ordinal as u64);
        w.uvar(self.selected_chunk_bytes as u64);
    }

    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        Ok(Self {
            input_index: r.uvar()? as usize,
            target_ordinal: r.uvar()? as usize,
            selected_chunk_bytes: r.uvar()? as usize,
        })
    }
}

impl ProductionBridgeSegment {
    fn encode(&self, w: &mut BinWriter) {
        w.uvar(self.input_index as u64);
        w.uvar(self.segment_idx as u64);
        w.uvar(self.start_target_ordinal as u64);
        w.uvar(self.end_target_ordinal as u64);
        w.uvar(self.window_count as u64);
    }

    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        Ok(Self {
            input_index: r.uvar()? as usize,
            segment_idx: r.uvar()? as usize,
            start_target_ordinal: r.uvar()? as usize,
            end_target_ordinal: r.uvar()? as usize,
            window_count: r.uvar()? as usize,
        })
    }
}

impl ProgramFile {
    fn encode(&self, w: &mut BinWriter) {
        w.string(&self.input);
        w.ivar(self.searched_total_piecewise_payload_exact);
        w.ivar(self.projected_default_total_piecewise_payload_exact);
        w.ivar(self.projected_unpriced_best_mix_total_piecewise_payload_exact);
        w.ivar(self.selected_total_piecewise_payload_exact);
        w.uvar(self.target_window_count as u64);
        w.string(&self.override_path_mode);
        w.uvar(self.override_path_bytes_exact as u64);
        w.uvar(self.selected_override_window_count as u64);
        w.string(&self.bridge_object_kind);
        w.uvar(self.bridge_object_count as u64);
        w.uvar(self.bridge_object_window_count as u64);
        w.string(&self.bridge_object_path_mode);
        w.uvar(self.bridge_object_path_bytes_exact as u64);
        w.uvar(self.closure_override_count as u64);
        w.uvar(self.closure_override_run_count as u64);
        w.uvar(self.closure_max_override_run_length as u64);
        w.uvar(self.closure_untouched_window_count as u64);
        w.uvar(self.closure_override_density_ppm as u64);
        w.uvar(self.closure_untouched_window_pct_ppm as u64);
        w.uvar(self.closure_mode_penalty_exact as u64);
        w.uvar(self.closure_penalty_exact as u64);
        w.ivar(self.closure_total_exact);
    }

    fn decode(r: &mut BinReader<'_>, version: u8) -> Result<Self> {
        let mut out = Self {
            input: r.string()?,
            searched_total_piecewise_payload_exact: r.ivar()?,
            projected_default_total_piecewise_payload_exact: r.ivar()?,
            projected_unpriced_best_mix_total_piecewise_payload_exact: r.ivar()?,
            selected_total_piecewise_payload_exact: r.ivar()?,
            target_window_count: r.uvar()? as usize,
            override_path_mode: r.string()?,
            override_path_bytes_exact: r.uvar()? as usize,
            selected_override_window_count: r.uvar()? as usize,
            bridge_object_kind: "none".to_string(),
            bridge_object_count: 0,
            bridge_object_window_count: 0,
            bridge_object_path_mode: "none".to_string(),
            bridge_object_path_bytes_exact: 0,
            closure_override_count: 0,
            closure_override_run_count: 0,
            closure_max_override_run_length: 0,
            closure_untouched_window_count: 0,
            closure_override_density_ppm: 0,
            closure_untouched_window_pct_ppm: 0,
            closure_mode_penalty_exact: 0,
            closure_penalty_exact: 0,
            closure_total_exact: 0,
        };

        if version >= 7 {
            out.bridge_object_kind = r.string()?;
            out.bridge_object_count = r.uvar()? as usize;
            out.bridge_object_window_count = r.uvar()? as usize;
            out.bridge_object_path_mode = r.string()?;
            out.bridge_object_path_bytes_exact = r.uvar()? as usize;
        }

        if version >= 2 {
            out.closure_override_count = r.uvar()? as usize;
            out.closure_override_run_count = r.uvar()? as usize;
            out.closure_max_override_run_length = r.uvar()? as usize;
            out.closure_untouched_window_count = r.uvar()? as usize;
            out.closure_override_density_ppm = r.uvar()? as u32;
            out.closure_untouched_window_pct_ppm = r.uvar()? as u32;
            out.closure_mode_penalty_exact = r.uvar()? as usize;
            out.closure_penalty_exact = r.uvar()? as usize;
            out.closure_total_exact = r.ivar()?;
        }

        Ok(out)
    }
}

impl ProgramWindow {
    fn encode(&self, w: &mut BinWriter, version: u8) {
        w.uvar(self.input_index as u64);
        if version < 6 {
            w.string(&self.input);
        }
        w.uvar(self.window_idx as u64);
        w.uvar(self.target_ordinal as u64);
        w.uvar(self.start as u64);
        w.uvar(self.end as u64);
        w.uvar(self.span_bytes as u64);
        w.uvar(self.searched_payload_exact as u64);
        w.uvar(self.default_payload_exact as u64);
        w.uvar(self.best_payload_exact as u64);
        w.uvar(self.selected_payload_exact as u64);
        w.uvar(self.searched_chunk_bytes as u64);
        w.uvar(self.best_chunk_bytes as u64);
        w.uvar(self.selected_chunk_bytes as u64);
        w.ivar(self.selected_gain_exact);
    }

    fn decode(r: &mut BinReader<'_>, version: u8, inputs_by_index: &[String]) -> Result<Self> {
        let input_index = r.uvar()? as usize;
        let input = if version < 6 {
            r.string()?
        } else {
            if input_index >= inputs_by_index.len() {
                bail!(
                    "artifact: window input_index {} out of range {}",
                    input_index,
                    inputs_by_index.len()
                );
            }
            inputs_by_index[input_index].clone()
        };

        Ok(Self {
            input_index,
            input,
            window_idx: r.uvar()? as usize,
            target_ordinal: r.uvar()? as usize,
            start: r.uvar()? as usize,
            end: r.uvar()? as usize,
            span_bytes: r.uvar()? as usize,
            searched_payload_exact: r.uvar()? as usize,
            default_payload_exact: r.uvar()? as usize,
            best_payload_exact: r.uvar()? as usize,
            selected_payload_exact: r.uvar()? as usize,
            searched_chunk_bytes: r.uvar()? as usize,
            best_chunk_bytes: r.uvar()? as usize,
            selected_chunk_bytes: r.uvar()? as usize,
            selected_gain_exact: r.ivar()?,
        })
    }
}

impl ProgramOverride {
    fn encode(&self, w: &mut BinWriter, version: u8) {
        w.uvar(self.input_index as u64);
        if version < 6 {
            w.string(&self.input);
        }
        w.uvar(self.window_idx as u64);
        w.uvar(self.target_ordinal as u64);
        w.uvar(self.best_chunk_bytes as u64);
        w.uvar(self.default_payload_exact as u64);
        w.uvar(self.best_payload_exact as u64);
        w.uvar(self.gain_exact as u64);
    }

    fn decode(r: &mut BinReader<'_>, version: u8, inputs_by_index: &[String]) -> Result<Self> {
        let input_index = r.uvar()? as usize;
        let input = if version < 6 {
            r.string()?
        } else {
            if input_index >= inputs_by_index.len() {
                bail!(
                    "artifact: override input_index {} out of range {}",
                    input_index,
                    inputs_by_index.len()
                );
            }
            inputs_by_index[input_index].clone()
        };

        Ok(Self {
            input_index,
            input,
            window_idx: r.uvar()? as usize,
            target_ordinal: r.uvar()? as usize,
            best_chunk_bytes: r.uvar()? as usize,
            default_payload_exact: r.uvar()? as usize,
            best_payload_exact: r.uvar()? as usize,
            gain_exact: r.uvar()? as usize,
        })
    }
}

impl ProgramBridgeSegment {
    fn encode(&self, w: &mut BinWriter, version: u8) {
        w.uvar(self.input_index as u64);
        if version < 6 {
            w.string(&self.input);
        }
        w.uvar(self.segment_idx as u64);
        w.uvar(self.start_window_idx as u64);
        w.uvar(self.end_window_idx as u64);
        w.uvar(self.start_target_ordinal as u64);
        w.uvar(self.end_target_ordinal as u64);
        w.uvar(self.window_count as u64);
        w.uvar(self.default_payload_exact as u64);
        w.uvar(self.best_payload_exact as u64);
        w.uvar(self.gain_exact as u64);
    }

    fn decode(r: &mut BinReader<'_>, version: u8, inputs_by_index: &[String]) -> Result<Self> {
        let input_index = r.uvar()? as usize;
        let input = if version < 6 {
            r.string()?
        } else {
            if input_index >= inputs_by_index.len() {
                bail!(
                    "artifact: bridge segment input_index {} out of range {}",
                    input_index,
                    inputs_by_index.len()
                );
            }
            inputs_by_index[input_index].clone()
        };

        Ok(Self {
            input_index,
            input,
            segment_idx: r.uvar()? as usize,
            start_window_idx: r.uvar()? as usize,
            end_window_idx: r.uvar()? as usize,
            start_target_ordinal: r.uvar()? as usize,
            end_target_ordinal: r.uvar()? as usize,
            window_count: r.uvar()? as usize,
            default_payload_exact: r.uvar()? as usize,
            best_payload_exact: r.uvar()? as usize,
            gain_exact: r.uvar()? as usize,
        })
    }
}

fn hydrate_closure_metrics(artifact: &mut LawProgramArtifact) {
    let mut ordinals_by_input = BTreeMap::<String, Vec<usize>>::new();
    for row in &artifact.overrides {
        ordinals_by_input
            .entry(row.input.clone())
            .or_default()
            .push(row.target_ordinal);
    }

    let mut closure_override_count = 0usize;
    let mut closure_override_run_count = 0usize;
    let mut closure_max_override_run_length = 0usize;
    let mut closure_untouched_window_count = 0usize;
    let mut closure_mode_penalty_exact = 0usize;
    let mut closure_penalty_exact = 0usize;

    for file in &mut artifact.files {
        let ordinals = ordinals_by_input.remove(&file.input).unwrap_or_default();
        let shape = compute_closure_shape_metrics(
            override_path_mode_from_str(&file.override_path_mode),
            file.override_path_bytes_exact,
            &ordinals,
            file.target_window_count,
        );

        file.closure_override_count = shape.override_count;
        file.closure_override_run_count = shape.override_run_count;
        file.closure_max_override_run_length = shape.max_override_run_length;
        file.closure_untouched_window_count = shape.untouched_window_count;
        file.closure_override_density_ppm = shape.override_density_ppm;
        file.closure_untouched_window_pct_ppm = shape.untouched_window_pct_ppm;
        file.closure_mode_penalty_exact = shape.mode_penalty_exact;
        file.closure_penalty_exact = shape.closure_penalty_exact;
        file.closure_total_exact = file
            .selected_total_piecewise_payload_exact
            .saturating_add(shape.closure_penalty_exact as i64);

        closure_override_count += shape.override_count;
        closure_override_run_count += shape.override_run_count;
        closure_max_override_run_length =
            closure_max_override_run_length.max(shape.max_override_run_length);
        closure_untouched_window_count += shape.untouched_window_count;
        closure_mode_penalty_exact += shape.mode_penalty_exact;
        closure_penalty_exact += shape.closure_penalty_exact;
    }

    artifact.summary.closure_override_count = closure_override_count;
    artifact.summary.closure_override_run_count = closure_override_run_count;
    artifact.summary.closure_max_override_run_length = closure_max_override_run_length;
    artifact.summary.closure_untouched_window_count = closure_untouched_window_count;
    artifact.summary.closure_override_density_ppm = if artifact.summary.target_window_count == 0 {
        0
    } else {
        scaled_ppm(closure_override_count, artifact.summary.target_window_count)
    };
    artifact.summary.closure_untouched_window_pct_ppm = if artifact.summary.target_window_count == 0 {
        1_000_000
    } else {
        scaled_ppm(closure_untouched_window_count, artifact.summary.target_window_count)
    };
    artifact.summary.closure_mode_penalty_exact = closure_mode_penalty_exact;
    artifact.summary.closure_penalty_exact = closure_penalty_exact;
    artifact.summary.closure_total_exact = artifact
        .summary
        .selected_total_piecewise_payload_exact
        .saturating_add(closure_penalty_exact as i64);

    if artifact.bridge_segments.is_empty() {
        artifact.bridge_segments = derive_bridge_segments_from_overrides(&artifact.overrides);
    }
}

fn hydrate_bridge_object_metadata(artifact: &mut LawProgramArtifact) {
    let segments_by_input = bridge_segments_by_input(&artifact.bridge_segments);

    for (file_idx, file) in artifact.files.iter_mut().enumerate() {
        let bridge_segment_count = segments_by_input.get(&file_idx).map(|v| v.len()).unwrap_or(0);
        let (
            kind,
            object_count,
            object_window_count,
            path_mode,
            path_bytes,
        ) = bridge_object_metadata_from_parts(
            override_path_mode_from_str(&file.override_path_mode),
            file.selected_override_window_count,
            bridge_segment_count,
            file.override_path_bytes_exact,
        );

        file.bridge_object_kind = kind;
        file.bridge_object_count = object_count;
        file.bridge_object_window_count = object_window_count;
        file.bridge_object_path_mode = path_mode;
        file.bridge_object_path_bytes_exact = path_bytes;
    }

    let (
        kind,
        object_count,
        object_window_count,
        path_mode,
        path_bytes,
    ) = bridge_object_metadata_from_parts(
        override_path_mode_from_str(&artifact.summary.override_path_mode),
        artifact.summary.selected_override_window_count,
        artifact.bridge_segments.len(),
        artifact.summary.override_path_bytes_exact,
    );

    artifact.summary.bridge_object_kind = kind;
    artifact.summary.bridge_object_count = object_count;
    artifact.summary.bridge_object_window_count = object_window_count;
    artifact.summary.bridge_object_path_mode = path_mode;
    artifact.summary.bridge_object_path_bytes_exact = path_bytes;
}

fn backfill_bridge_object_metadata_if_missing(artifact: &mut LawProgramArtifact) {
    let segments_by_input = bridge_segments_by_input(&artifact.bridge_segments);

    for (file_idx, file) in artifact.files.iter_mut().enumerate() {
        let bridge_segment_count = segments_by_input.get(&file_idx).map(|v| v.len()).unwrap_or(0);
        let (
            kind,
            object_count,
            object_window_count,
            path_mode,
            path_bytes,
        ) = bridge_object_metadata_from_parts(
            override_path_mode_from_str(&file.override_path_mode),
            file.selected_override_window_count,
            bridge_segment_count,
            file.override_path_bytes_exact,
        );

        if file.bridge_object_kind == "none" && object_count > 0 {
            file.bridge_object_kind = kind;
        }
        if file.bridge_object_count == 0 && object_count > 0 {
            file.bridge_object_count = object_count;
        }
        if file.bridge_object_window_count == 0 && object_window_count > 0 {
            file.bridge_object_window_count = object_window_count;
        }
        if file.bridge_object_path_mode == "none" && path_mode != "none" {
            file.bridge_object_path_mode = path_mode;
        }
        if file.bridge_object_path_bytes_exact == 0 && path_bytes > 0 {
            file.bridge_object_path_bytes_exact = path_bytes;
        }
    }

    let (
        kind,
        object_count,
        object_window_count,
        path_mode,
        path_bytes,
    ) = bridge_object_metadata_from_parts(
        override_path_mode_from_str(&artifact.summary.override_path_mode),
        artifact.summary.selected_override_window_count,
        artifact.bridge_segments.len(),
        artifact.summary.override_path_bytes_exact,
    );

    if artifact.summary.bridge_object_kind == "none" && object_count > 0 {
        artifact.summary.bridge_object_kind = kind;
    }
    if artifact.summary.bridge_object_count == 0 && object_count > 0 {
        artifact.summary.bridge_object_count = object_count;
    }
    if artifact.summary.bridge_object_window_count == 0 && object_window_count > 0 {
        artifact.summary.bridge_object_window_count = object_window_count;
    }
    if artifact.summary.bridge_object_path_mode == "none" && path_mode != "none" {
        artifact.summary.bridge_object_path_mode = path_mode;
    }
    if artifact.summary.bridge_object_path_bytes_exact == 0 && path_bytes > 0 {
        artifact.summary.bridge_object_path_bytes_exact = path_bytes;
    }
}

fn bridge_object_metadata_from_parts(
    mode: OverridePathMode,
    selected_override_window_count: usize,
    bridge_segment_count: usize,
    path_bytes_exact: usize,
) -> (String, usize, usize, String, usize) {
    let kind = bridge_object_kind_from_shape(
        mode,
        selected_override_window_count,
        bridge_segment_count,
    );

    if kind == BridgeObjectKind::None {
        return (
            "none".to_string(),
            0,
            0,
            "none".to_string(),
            0,
        );
    }

    (
        kind.as_str().to_string(),
        bridge_segment_count,
        selected_override_window_count,
        mode.as_str().to_string(),
        path_bytes_exact,
    )
}

fn bridge_segments_by_input(
    bridge_segments: &[ProgramBridgeSegment],
) -> BTreeMap<usize, Vec<&ProgramBridgeSegment>> {
    let mut out = BTreeMap::<usize, Vec<&ProgramBridgeSegment>>::new();
    for row in bridge_segments {
        out.entry(row.input_index).or_default().push(row);
    }
    out
}

fn derive_bridge_segments_from_overrides(
    overrides: &[ProgramOverride],
) -> Vec<ProgramBridgeSegment> {
    let mut grouped = BTreeMap::<(usize, String), Vec<&ProgramOverride>>::new();
    for row in overrides {
        grouped
            .entry((row.input_index, row.input.clone()))
            .or_default()
            .push(row);
    }

    let mut out = Vec::<ProgramBridgeSegment>::new();
    for ((input_index, input), mut rows) in grouped {
        rows.sort_by_key(|row| (row.target_ordinal, row.window_idx));
        let ordinals = rows.iter().map(|row| row.target_ordinal).collect::<Vec<_>>();
        let runs = ordinal_runs(&ordinals);
        let mut cursor = 0usize;

        for (segment_idx, (_start, run_len)) in runs.into_iter().enumerate() {
            let chunk = &rows[cursor..cursor + run_len];
            let first = chunk.first().expect("bridge segment should have first row");
            let last = chunk.last().expect("bridge segment should have last row");
            let default_payload_exact = chunk
                .iter()
                .map(|row| row.default_payload_exact)
                .sum::<usize>();
            let best_payload_exact = chunk
                .iter()
                .map(|row| row.best_payload_exact)
                .sum::<usize>();

            out.push(ProgramBridgeSegment {
                input_index,
                input: input.clone(),
                segment_idx,
                start_window_idx: first.window_idx,
                end_window_idx: last.window_idx,
                start_target_ordinal: first.target_ordinal,
                end_target_ordinal: last.target_ordinal,
                window_count: chunk.len(),
                default_payload_exact,
                best_payload_exact,
                gain_exact: default_payload_exact.saturating_sub(best_payload_exact),
            });
            cursor += run_len;
        }
    }

    out.sort_by_key(|row| {
        (
            row.input_index,
            row.start_target_ordinal,
            row.end_target_ordinal,
            row.segment_idx,
        )
    });
    out
}

fn ordinal_runs(ordinals: &[usize]) -> Vec<(usize, usize)> {
    if ordinals.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::new();
    let mut start = ordinals[0];
    let mut len = 1usize;
    let mut prev = ordinals[0];

    for &ordinal in &ordinals[1..] {
        if ordinal == prev + 1 {
            len += 1;
        } else {
            out.push((start, len));
            start = ordinal;
            len = 1;
        }
        prev = ordinal;
    }

    out.push((start, len));
    out
}

fn override_path_mode_from_str(raw: &str) -> OverridePathMode {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix("mixed(")
        .map(|v| v.trim_end_matches(')'))
        .unwrap_or(trimmed);

    let mut has_none = false;
    let mut has_bridge = false;
    let mut has_delta = false;
    let mut has_runs = false;
    let mut has_ordinals = false;

    for token in inner.split(',').map(|v| v.trim()).filter(|v| !v.is_empty()) {
        match token {
            "none" => has_none = true,
            "bridge" => has_bridge = true,
            "delta" => has_delta = true,
            "runs" => has_runs = true,
            "ordinals" => has_ordinals = true,
            _ => has_ordinals = true,
        }
    }

    if has_ordinals {
        OverridePathMode::Ordinals
    } else if has_bridge {
        OverridePathMode::Bridge
    } else if has_runs {
        OverridePathMode::Runs
    } else if has_delta {
        OverridePathMode::Delta
    } else if has_none {
        OverridePathMode::None
    } else {
        OverridePathMode::Ordinals
    }
}

fn scaled_ppm(num: usize, den: usize) -> u32 {
    if den == 0 {
        return 0;
    }
    (((num as u128) * 1_000_000u128) / den as u128) as u32
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn fixture_input_bytes() -> Vec<u8> {
        (0..512).map(|idx| (idx & 0xff) as u8).collect()
    }

    fn write_fixture_input_file() -> String {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "k8dnz_apex_law_program_fixture_{}_{}.bin",
            std::process::id(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::write(&path, fixture_input_bytes()).expect("write fixture input bytes");
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn override_path_mode_from_str_accepts_bridge_and_mixed_modes() {
        assert_eq!(override_path_mode_from_str("bridge"), OverridePathMode::Bridge);
        assert_eq!(override_path_mode_from_str("mixed(bridge,delta)"), OverridePathMode::Bridge);
        assert_eq!(override_path_mode_from_str("mixed(delta,runs)"), OverridePathMode::Runs);
        assert_eq!(override_path_mode_from_str("mixed(delta)"), OverridePathMode::Delta);
        assert_eq!(override_path_mode_from_str("mixed(none,runs)"), OverridePathMode::Runs);
        assert_eq!(override_path_mode_from_str("mixed(ordinals,runs)"), OverridePathMode::Ordinals);
    }

    fn fixture_artifact() -> LawProgramArtifact {
        let input_path = write_fixture_input_file();
        LawProgramArtifact {
            config: ReplayConfig {
                recipe: "configs/tuned_validated.k8r".to_string(),
                inputs: vec![input_path.clone()],
                max_ticks: 20,
                window_bytes: 256,
                step_bytes: 256,
                max_windows: 2,
                seed_from: 0,
                seed_count: 64,
                seed_step: 1,
                recipe_seed: 1,
                chunk_sweep: "32,64".to_string(),
                chunk_search_objective: "raw".to_string(),
                chunk_raw_slack: 1,
                map_max_depth: 0,
                map_depth_shift: 1,
                boundary_band_sweep: "8,12".to_string(),
                boundary_delta: 1,
                field_margin_sweep: "4,8".to_string(),
                newline_margin_add: 0,
                space_to_newline_margin_add: 0,
                newline_share_ppm_min: 0,
                newline_override_budget: 0,
                newline_demote_margin_sweep: "0,4".to_string(),
                newline_demote_keep_ppm_min: 0,
                newline_demote_keep_min: 0,
                newline_only_from_spacelike: true,
                merge_gap_bytes: 0,
                allow_overlap_scout: false,
                freeze_boundary_band: Some(12),
                freeze_field_margin: Some(4),
                freeze_newline_demote_margin: Some(0),
                local_chunk_sweep: "32,64,96".to_string(),
                local_chunk_search_objective: None,
                local_chunk_raw_slack: None,
                default_local_chunk_bytes_arg: Some(96),
                tune_default_body: true,
                default_body_chunk_sweep: Some("64,96".to_string()),
                body_select_objective: "closure-total".to_string(),
                emit_body_scoreboard: false,
                skip_compare_surfaces: false,
                closure_bridge_first: true,
                min_override_gain_exact: 1,
                exact_subset_limit: 8,
                global_law_id_arg: None,
            },
            summary: ProgramSummary {
                recipe: "configs/tuned_validated.k8r".to_string(),
                file_count: 1,
                honest_file_count: 1,
                union_law_count: 1,
                target_global_law_id: "G1".to_string(),
                target_global_law_path_hits: 1,
                target_global_law_file_count: 1,
                target_global_law_total_window_count: 2,
                target_global_law_total_segment_count: 0,
                target_global_law_total_covered_bytes: 512,
                target_global_law_dominant_knob_signature: "sig".to_string(),
                eval_boundary_band: 12,
                eval_field_margin: 4,
                eval_newline_demote_margin: 0,
                eval_chunk_search_objective: "raw".to_string(),
                eval_chunk_raw_slack: 1,
                eval_chunk_candidates: "32,64".to_string(),
                eval_chunk_candidate_count: 2,
                default_local_chunk_bytes: 96,
                default_local_chunk_window_wins: 2,
                searched_total_piecewise_payload_exact: 1000,
                projected_default_total_piecewise_payload_exact: 980,
                delta_default_total_piecewise_payload_exact: -20,
                projected_unpriced_best_mix_total_piecewise_payload_exact: 975,
                delta_unpriced_best_mix_total_piecewise_payload_exact: -25,
                selected_total_piecewise_payload_exact: 985,
                delta_selected_total_piecewise_payload_exact: -15,
                target_window_count: 2,
                searched_target_window_payload_exact: 220,
                default_target_window_payload_exact: 200,
                best_mix_target_window_payload_exact: 195,
                selected_target_window_payload_exact: 200,
                delta_selected_target_window_payload_exact: -20,
                override_path_mode: "bridge".to_string(),
                override_path_bytes_exact: 1,
                selected_override_window_count: 1,
                bridge_object_kind: "singleton".to_string(),
                bridge_object_count: 1,
                bridge_object_window_count: 1,
                bridge_object_path_mode: "bridge".to_string(),
                bridge_object_path_bytes_exact: 1,
                improved_target_window_count: 2,
                equal_target_window_count: 0,
                worsened_target_window_count: 0,
                closure_override_count: 1,
                closure_override_run_count: 1,
                closure_max_override_run_length: 1,
                closure_untouched_window_count: 1,
                closure_override_density_ppm: 500_000,
                closure_untouched_window_pct_ppm: 500_000,
                closure_mode_penalty_exact: 0,
                closure_penalty_exact: 106,
                closure_total_exact: 1091,
                artifact_selection_kind: "anchored-bridge-overlay".to_string(),
                artifact_selection_reason:
                    "bridge comparator accepted overlay: bridge closure improved".to_string(),
                artifact_selection_used_bridge_comparator: true,
                artifact_selection_bridge_tie_codec_improved: false,
                artifact_selection_baseline_chunk_bytes: 96,
                artifact_selection_overlay_chunk_bytes: Some(96),
            },
            files: vec![ProgramFile {
                input: input_path.clone(),
                searched_total_piecewise_payload_exact: 1000,
                projected_default_total_piecewise_payload_exact: 980,
                projected_unpriced_best_mix_total_piecewise_payload_exact: 975,
                selected_total_piecewise_payload_exact: 985,
                target_window_count: 2,
                override_path_mode: "bridge".to_string(),
                override_path_bytes_exact: 1,
                selected_override_window_count: 1,
                bridge_object_kind: "singleton".to_string(),
                bridge_object_count: 1,
                bridge_object_window_count: 1,
                bridge_object_path_mode: "bridge".to_string(),
                bridge_object_path_bytes_exact: 1,
                closure_override_count: 1,
                closure_override_run_count: 1,
                closure_max_override_run_length: 1,
                closure_untouched_window_count: 1,
                closure_override_density_ppm: 500_000,
                closure_untouched_window_pct_ppm: 500_000,
                closure_mode_penalty_exact: 0,
                closure_penalty_exact: 106,
                closure_total_exact: 1091,
            }],
            windows: vec![
                ProgramWindow {
                    input_index: 0,
                    input: input_path.clone(),
                    window_idx: 0,
                    target_ordinal: 7,
                    start: 0,
                    end: 256,
                    span_bytes: 256,
                    searched_payload_exact: 100,
                    default_payload_exact: 90,
                    best_payload_exact: 90,
                    selected_payload_exact: 90,
                    searched_chunk_bytes: 64,
                    best_chunk_bytes: 96,
                    selected_chunk_bytes: 96,
                    selected_gain_exact: 0,
                },
                ProgramWindow {
                    input_index: 0,
                    input: input_path.clone(),
                    window_idx: 1,
                    target_ordinal: 8,
                    start: 256,
                    end: 512,
                    span_bytes: 256,
                    searched_payload_exact: 120,
                    default_payload_exact: 110,
                    best_payload_exact: 105,
                    selected_payload_exact: 105,
                    searched_chunk_bytes: 64,
                    best_chunk_bytes: 96,
                    selected_chunk_bytes: 96,
                    selected_gain_exact: 5,
                },
            ],
            overrides: vec![ProgramOverride {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 1,
                target_ordinal: 8,
                best_chunk_bytes: 96,
                default_payload_exact: 110,
                best_payload_exact: 105,
                gain_exact: 5,
            }],
            bridge_segments: vec![ProgramBridgeSegment {
                input_index: 0,
                input: input_path.clone(),
                segment_idx: 0,
                start_window_idx: 0,
                end_window_idx: 1,
                start_target_ordinal: 7,
                end_target_ordinal: 8,
                window_count: 2,
                default_payload_exact: 200,
                best_payload_exact: 195,
                gain_exact: 5,
            }],
        }
    }

    #[test]
    fn encode_decode_preserves_explicit_bridge_segments_even_with_overrides() {
        let artifact = fixture_artifact();
        let bytes = artifact.encode().unwrap();
        let decoded = LawProgramArtifact::decode(&bytes).unwrap();

        assert_eq!(decoded.bridge_segments.len(), 1);
        assert_eq!(decoded.bridge_segments[0].start_target_ordinal, 7);
        assert_eq!(decoded.bridge_segments[0].end_target_ordinal, 8);
        assert_eq!(decoded.bridge_segments[0].window_count, 2);
        assert_eq!(decoded.overrides.len(), 1);
        assert_eq!(decoded.summary.bridge_object_kind, "singleton");
        assert_eq!(decoded.files[0].bridge_object_path_mode, "bridge");
    }

    #[test]
    fn decode_old_summary_backfills_bridge_object_metadata() {
        let mut artifact = fixture_artifact();
        artifact.summary.bridge_object_kind = "none".to_string();
        artifact.summary.bridge_object_count = 0;
        artifact.summary.bridge_object_window_count = 0;
        artifact.summary.bridge_object_path_mode = "none".to_string();
        artifact.summary.bridge_object_path_bytes_exact = 0;

        backfill_bridge_object_metadata_if_missing(&mut artifact);

        assert_eq!(artifact.summary.bridge_object_kind, "singleton");
        assert_eq!(artifact.summary.bridge_object_count, 1);
        assert_eq!(artifact.summary.bridge_object_window_count, 1);
        assert_eq!(artifact.summary.bridge_object_path_mode, "bridge");
        assert_eq!(artifact.summary.bridge_object_path_bytes_exact, 1);
    }

    #[test]
    fn production_artifact_v2_roundtrip_carries_window_manifest() {
        let truth = fixture_artifact();
        let production = ProductionReplayArtifact::from_truth_artifact(&truth);
        let bytes = production.encode().unwrap();
        let decoded = ProductionReplayArtifact::decode(&bytes).unwrap();

        assert!(!decoded.window_manifest.is_empty());
        assert_eq!(decoded.window_manifest.len(), truth.windows.len());
        assert_eq!(decoded.window_manifest[0].input_index, truth.windows[0].input_index);
        assert!(decoded.selected_window_materialization.is_empty());
        assert_eq!(decoded.window_manifest[0].window_idx, truth.windows[0].window_idx);
        assert_eq!(decoded.window_manifest[0].target_ordinal, truth.windows[0].target_ordinal);
        assert_eq!(decoded.window_manifest[0].start, truth.windows[0].start);
        assert_eq!(decoded.window_manifest[0].end, truth.windows[0].end);
        assert_eq!(
            decoded.window_manifest[0].selected_chunk_bytes,
            truth.windows[0].selected_chunk_bytes
        );
    }


    #[test]
    fn production_artifact_decode_plan_orders_manifest_for_decoder_seed_surface() {
        let truth = fixture_artifact();
        let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

        production.validate_for_decode().unwrap();
        let plan = production.decode_plan().unwrap();

        assert!(plan.recipe.starts_with("ARK1S:"));
        assert_eq!(plan.target_global_law_id, "G1");
        assert_eq!(plan.default_local_chunk_bytes, 96);
        assert_eq!(plan.target_window_count, truth.windows.len());
        assert_eq!(plan.inputs.len(), 1);
        assert_eq!(plan.inputs[0].input_index, 0);
        assert_eq!(plan.inputs[0].input, truth.config.inputs[0]);
        assert_eq!(plan.inputs[0].target_window_count, truth.windows.len());
        assert_eq!(plan.inputs[0].windows[0].start, 0);
        assert_eq!(plan.inputs[0].windows[0].end, 256);
        assert_eq!(plan.inputs[0].windows[1].target_ordinal, 8);
    }

    #[test]
    fn production_artifact_validate_rejects_non_default_chunk_without_override_entry() {
        let mut truth = fixture_artifact();
        truth.windows[0].selected_chunk_bytes = 64;

        let mut production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);
        production.chunk_overrides.clear();

        let err = production.validate_for_decode().unwrap_err();
        let rendered = format!("{err:#}");
        assert!(rendered.contains("without chunk override entry"));
    }

}
