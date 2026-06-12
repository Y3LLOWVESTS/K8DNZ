I went through the new blueprint, the running notes, and the current repo layout. The right move is to add a **small `timeexp` slice inside the existing workspace**, not a new crate. The notes already point to a separate `time_experiment/` branch workspace plus new `k8dnz-core/src/timeexp/` and `k8dnz-cli/src/cmd/timeexp/` modules, and the current repo already has the reusable pieces we want under `fixed`, `dynamics`, `field`, `repr`, `signal`, and command folders.  

My recommendation is to use the notes’ minimal layout as the spine, but expand it slightly so the scaffold is clean on day one: add `types.rs` in core, `common.rs` in CLI, and a few focused tests. That gives you a deterministic MVP without dragging in `.ark1`/`.ark2`, Merkle, or production artifact work, which the blueprint explicitly says to avoid for this branch.  

## Recommended new file tree

```text
time_experiment/
  README.md
  data/
    .gitkeep
  runs/
    mode1/.gitkeep
    mode2/.gitkeep
    mode4/.gitkeep
    mode8/.gitkeep
  reports/.gitkeep
  seeds/.gitkeep
  nulls/.gitkeep
  replay/.gitkeep

crates/k8dnz-core/src/timeexp/
  mod.rs
  types.rs
  generator.rs
  plurality.rs
  srtm.rs
  nulls.rs
  nsg.rs
  metrics.rs

crates/k8dnz-cli/src/cmd/timeexp/
  mod.rs
  common.rs
  freeze.rs
  fit.rs
  replay.rs
  sweep.rs
  null_analyze.rs
  nsg_fit.rs

crates/k8dnz-core/tests/
  timeexp_determinism.rs
  timeexp_plurality_roundtrip.rs
  timeexp_srtm_roundtrip.rs

crates/k8dnz-cli/tests/
  timeexp_smoke.rs
```

## What each file should do

### `time_experiment/README.md`

A branch-local explainer for the primitive probe only. It should define the frozen-sample workflow, directory meanings, and the “tiny law + tiny seed + SRTM” doctrine so this branch stays isolated from artifact-era work. The notes already define this directory shape and visible run-output style. 

### `time_experiment/data/.gitkeep`

Keeps the frozen sample directory in the repo. The first real artifact here will be `genesis1_first100.bin`, because the blueprint says the branch should start from the first 100 bytes of `Genesis1.txt`. 

### `time_experiment/runs/mode1/.gitkeep`

Holds 1-bit run outputs. This mode is important because the blueprint wants all four pluralities compared empirically, not philosophically. 

### `time_experiment/runs/mode2/.gitkeep`

Same as above for 2-bit runs. Keeps sweeps and single-run proofs visibly separated.

### `time_experiment/runs/mode4/.gitkeep`

Same for 4-bit runs. This mode will probably be one of the most interesting tradeoff points between easier hits and fewer scheduled events.

### `time_experiment/runs/mode8/.gitkeep`

Same for 8-bit runs. This gives you the honest byte-like mode the notes want tested against the smaller alphabets. 

### `time_experiment/reports/.gitkeep`

For summary reports and scoreboards across runs. This keeps branch-level analysis separate from per-run output folders.

### `time_experiment/seeds/.gitkeep`

For deterministic sweep inputs and saved best-seed lists. The blueprint explicitly wants bounded, reproducible seed sweeps. 

### `time_experiment/nulls/.gitkeep`

For null-stream and null-scaffold exports. This becomes useful only after raw SRTM fitting works, which matches the branch doctrine. 

### `time_experiment/replay/.gitkeep`

For replay proofs and reconstructed outputs from stored run directories. This gives the branch a visible “did it rebuild exactly?” surface without touching `.ark1` or `.ark2`.

---

## Core module files

The notes already suggest a minimal `timeexp` module set in `k8dnz-core`. I agree with that, but I would add `types.rs` so interfaces stay stable and don’t sprawl across modules. 

### `crates/k8dnz-core/src/timeexp/mod.rs`

Module entry point. Re-export the stable types and functions the CLI needs, so the CLI never reaches into internal helpers directly.

### `crates/k8dnz-core/src/timeexp/types.rs`

Shared structs and enums for the experiment: `TimeExpRecipe`, `TimeExpSeed`, `PluralityMode`, `FitConfig`, `RunArtifacts`, `SrtmEntry`, `NullStats`, and `CoverageStats`. This file is the contract layer that keeps later rewrites localized.

### `crates/k8dnz-core/src/timeexp/generator.rs`

Implements the primitive rim generator. It should reuse the current fixed-point cadence doctrine and as much of the existing `fixed`, `dynamics`, and `field` code as possible instead of duplicating those layers. The current repo already has those reusable modules in place.  

### `crates/k8dnz-core/src/timeexp/plurality.rs`

Converts bytes to 1/2/4/8-bit target symbol streams and packs them back during replay. This is the clean place for plurality-specific math so `fit.rs` and `replay.rs` do not become bit-manipulation dumps.

### `crates/k8dnz-core/src/timeexp/srtm.rs`

Owns the Sequential Rim Timemap logic: first-future-hit fitting, monotone time validation, delta creation, and simple encodings for comparison. This is the heart of the primitive experiment because the mathematical core in the blueprint is `τ_i = min{ t > τ_{i-1} | G_s(t)=x_i }`. 

### `crates/k8dnz-core/src/timeexp/nulls.rs`

Extracts null stream statistics from a generator run and relates nulls to valid hits. This stays separate from `srtm.rs` so the raw fit path remains simple and the null work stays optional until later, as the notes recommend. 

### `crates/k8dnz-core/src/timeexp/nsg.rs`

A stub-first module for the Null-Structured SRTM Generator. In the first scaffold it should only define the API, placeholder models, and win-condition comparison against raw SRTM size. That prevents `null_analyze` code from hard-wiring itself to one future NSG design too early. 

### `crates/k8dnz-core/src/timeexp/metrics.rs`

Computes coverage, first-occurrence stats, return-time stats, delta histograms, and raw-vs-closure scores. The notes explicitly say success should be judged by more than the smallest raw timetable, so this file should hold both the raw codec score and the closure score bookkeeping. 

---

## CLI files

The notes already call for a dedicated `timeexp` command group under `k8dnz-cli/src/cmd/`, which fits the current command-oriented repo structure exactly.  

### `crates/k8dnz-cli/src/cmd/timeexp/mod.rs`

Registers the subcommands and dispatches to the leaf files. Keep it thin.

### `crates/k8dnz-cli/src/cmd/timeexp/common.rs`

Shared CLI helpers: load bytes, parse seed hex, make output directories, write reports, write previews, and read run-dir metadata back. This keeps `fit`, `replay`, and `sweep` from copying the same file-system code.

### `crates/k8dnz-cli/src/cmd/timeexp/freeze.rs`

Creates the frozen 100-byte sample and the hex mirror in `time_experiment/data/`. This deserves its own command because freezing the sample is stage zero in the blueprint and should be reproducible with one obvious entrypoint. 

### `crates/k8dnz-cli/src/cmd/timeexp/fit.rs`

Runs one seed in one plurality mode, generates the rim stream, builds the raw SRTM, writes the run directory, and emits the report. This is the first real branch executable the notes call for. 

### `crates/k8dnz-cli/src/cmd/timeexp/replay.rs`

Loads a run directory, regenerates the stream from the stored seed and law, replays the SRTM, repacks the symbols, and writes `replay.bin`. This is the exact proof path for “tiny seed + tiny law + stored SRTM” replay. 

### `crates/k8dnz-cli/src/cmd/timeexp/sweep.rs`

Runs bounded deterministic seed sweeps for one plurality mode and writes a ranked scoreboard. This must stay separate from `fit.rs` because sweep logic will grow quickly and you do not want the single-run path buried in sweep orchestration. 

### `crates/k8dnz-cli/src/cmd/timeexp/null_analyze.rs`

Reads best runs and emits null-run statistics plus simple scaffold candidates. It should not attempt full NSG fitting yet; it only prepares the evidence layer the notes call for. 

### `crates/k8dnz-cli/src/cmd/timeexp/nsg_fit.rs`

Experimental command for comparing candidate generated timemap laws against the best raw encoded SRTM. This should start as a narrow prototype command, not a broad framework.

---

## Tests

The current repo already leans heavily on focused tests around determinism, roundtrips, and invariants, so the new scaffold should follow that exact pattern. 

### `crates/k8dnz-core/tests/timeexp_determinism.rs`

Proves that identical recipe + seed + target mode gives identical rim stream previews, SRTM, and replay bytes every run.

### `crates/k8dnz-core/tests/timeexp_plurality_roundtrip.rs`

Proves byte-to-symbol and symbol-to-byte roundtrips for 1/2/4/8-bit modes. This catches subtle packing bugs early.

### `crates/k8dnz-core/tests/timeexp_srtm_roundtrip.rs`

Builds a tiny synthetic target, fits an SRTM, replays it, and verifies exact recovery. This is the direct truth test for the primitive branch.

### `crates/k8dnz-cli/tests/timeexp_smoke.rs`

Runs a tiny end-to-end command smoke test: freeze sample, fit one tiny run, replay it, and verify exact output file equality.

---

## Two files you will also need to patch

These are not new, but they must change for the scaffold to be visible.

### `crates/k8dnz-core/src/lib.rs`

Add `pub mod timeexp;` and export only the small stable pieces the CLI needs. The file already acts as the top-level export surface for sibling modules. 

### `crates/k8dnz-cli/src/cmd/mod.rs`

Register `pub mod timeexp;` and wire the new command group into the existing CLI dispatch tree. The repo already organizes commands this way. 

---

## My strongest recommendation

Do **not** create a new crate for this. Put the experiment in:

* `k8dnz-core/src/timeexp/`
* `k8dnz-cli/src/cmd/timeexp/`
* `time_experiment/` at repo root for visible artifacts

That matches the notes, reuses the existing deterministic engine layers, and honors the branch guardrail that this should be a **primitive probe**, not another artifact framework.  
