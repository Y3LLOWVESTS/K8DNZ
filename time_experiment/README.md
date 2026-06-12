# Time Experiment Scaffold

This scaffold is a **primitive probe** for the new K8DNZ time experiment.

It is intentionally isolated from `.ark1`, `.ark2`, Merkle, bridge-aware artifact work, and production packaging. The goal is to provide a clean place to build the first `fit -> replay -> sweep -> null analyze -> nsg` loop around a deterministic rim generator and a Sequential Rim Timemap (SRTM).

## Branch doctrine

1. Sequential truth only
2. Deterministic generator only
3. Tiny generator state
4. Primitive before sophistication
5. Honest byte accounting
6. Nulls only if they help SRTM closure

## What this zip includes

- root `time_experiment/` layout for visible run artifacts
- `k8dnz-core/src/timeexp/` stub modules
- `k8dnz-cli/src/cmd/timeexp/` stub commands
- placeholder tests that keep the scaffold visible in the repo

## What this zip does **not** patch automatically

If you later want the new modules wired into the live workspace, you will still need to patch:

- `crates/k8dnz-core/src/lib.rs`
- `crates/k8dnz-cli/src/cmd/mod.rs`

Those two edits are intentionally left out of this scaffold zip so it remains a safe drop-in.

## Suggested next order

1. Freeze the first 100 bytes of `text/Genesis1.txt`
2. Replace the placeholder generator with a cadence-faithful primitive generator
3. Run `fit` and `replay` on the frozen sample
4. Only after exact replay works, add sweeps and null analysis
