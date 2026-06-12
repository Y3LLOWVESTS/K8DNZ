<!-- K8DNZ-STATUS-NOTICE:BEGIN -->
> [!IMPORTANT]
> **Development status: paused.** Active development on K8DNZ is currently paused while project development is focused on **RustyOnions**. K8DNZ remains an experimental research prototype and is not production-ready or independently security-audited. Its compression, decompression, round-trip fidelity, data-integrity, compatibility, performance, and resource-use behavior are not guaranteed for every input, build, configuration, or failure condition. Do not use K8DNZ as the only copy or archive of important data. Keep independently verified backups and verify reconstructed output with cryptographic hashes or another independent integrity mechanism.
<!-- K8DNZ-STATUS-NOTICE:END -->


# K8DNZ / The Cadence Project (Rust)

> We now have an exact **program-only / pure-body** mode on the tracked Genesis1 truth cases, with the best `bridge_off` artifact reaching **701 bytes from the 4201-byte source** for about **83.3% total file compression**, while still replaying exactly with `selected_overrides=0` and `bridge_segments=0`.

> The project has now pivoted from “can program-only exist?” to **“how far can we push a minimal production artifact?”** Our stretch goal is to drive Genesis1 toward **92% to 95% compression**, then verify the same artifact family on **Genesis2, Genesis3, Genesis4, and Genesis5**, and only after that explore **cascading compression** (chain compression) as a second-order extension.

> Current speed is still honest-and-experimental: on a **2019 MacBook Pro with an i5**, the current law-program run is roughly **5 minutes for about 4KB of text**. That is slower than we want, but right now the project priority is to **maximize compression first**; speed optimization comes **after** we understand the real compression ceiling.

---

# Current status

K8DNZ is now in a much more concrete phase than before.

We have already proven:

- exact deterministic replay
- exact **program-only / pure-body** reconstruction on tracked Genesis1 truth probes
- substantial **recipe / knob compaction**
- a live **accepted bridge-aware artifact** on a quick probe where the artifact itself became the best surface

That means the project is no longer mainly asking:

> “Can program-only exist at all?”

It is now asking:

> “How small can the final compressed object become once we strip away non-essential artifact/provenance mass and keep only the true decoder-essential law?”

That distinction matters. The current recipe itself is already heavily compacted, so the biggest remaining headroom appears to be in the **artifact wrapper / provenance / truth surface**, not just in the raw recipe bytes.

---

# What we are building

K8DNZ is a deterministic codec prototype inspired by a simple but powerful mechanism:

- Two “dots” (A and C) free-orbit on equal-circumference circles in opposite directions at different speeds.
- When their phases align within a window ε, they enter **lockstep** on a truncated cone (frustum) whose small rim is B.
- In lockstep, the pair moves in perfect tandem on opposite sides (`Δ = 0.5` turns by default), spiraling to the large rim.
- At the rim, we sample a deterministic **field**, emit a deterministic token, and the next cycle begins.

The long-term goal is a codec where **recipe + seed + minimal object state** can deterministically regenerate large structured outputs, while exact reconstruction is preserved and the compressed object remains genuinely small.

---

# The current compression doctrine

The current project doctrine is:

1. **Exact replay first**
2. **Determinism first**
3. **Program-only / pure-body whenever possible**
4. **Sparse interruption language when body alone is not enough**
5. **No dictionary / no corpus cheat**
6. **Compression measured from file to final object**
7. **Max compression first, speed second**

The central unsolved target remains:

> **X = closed-form law-to-engine closure**

That means the final win is not “a clever patch list” or “just another container.”  
The real win is a low-dimensional cadence law plus a sparse enough object language that the artifact itself becomes the natural best explanation.

---

# Current milestone highlights

## 1) Exact program-only / pure-body mode is real

On the tracked Genesis1 truth cases, we now have exact `bridge_off` artifacts that replay with:

- `selected_overrides=0`
- `bridge_segments=0`

That means those cases are currently expressible using **body / knob data alone**.

The best current tracked pure-body artifact reaches:

- **701 bytes from 4201 bytes**
- about **83.3% total file compression**

This is one of the clearest milestones in the project so far.

## 2) Recipe compaction already succeeded

The recipe / knob payload itself has already been pushed down dramatically.

Conceptually, that means:

- the raw recipe is no longer the dominant byte problem
- the next serious compression work is mostly about **artifact structure**
- the remaining big byte targets are things like:
  - config / summary / file metadata
  - provenance / truth surface
  - windows / closure tables
  - production-vs-truth artifact split

## 3) Bridge-aware artifact materialization is now real

We also now have a quick probe where a **stable accepted bridge-aware artifact** becomes the best surface rather than trailing freeze.

That is important because it means:

- sparse bridge-aware objects are no longer only a frontier hint
- the artifact itself can now absorb at least some of the best structural advantage
- the next challenge is to make that behavior survive on the tracked truth probes and inside a smaller production artifact

---

# Compression targets from here

## Near-term target
Push Genesis1 from the current low-80s into the **high-80s** by removing non-decoder-essential artifact mass.

## Serious target
Push Genesis1 toward **92% compression** with a true minimal production artifact.

## Stretch target
Push Genesis1 toward **95% compression** if the artifact shell, bridge-object representation, and recursive structure all collapse further than they do today.

We are being honest here:

- **92% looks plausible**
- **95% is a stretch goal**
- we should not claim 95% until the final object really earns it

---

# How to run (current law-program path)

## Reproduce the current Genesis1 quick + truth cycle

```bash
K8DNZ_RUN_TESTS=0 K8DNZ_QUICK_REPLAY=1 K8DNZ_QUICK_COMPARE_SURFACES=1 bash scripts/run_apex_law_program.sh quick
K8DNZ_RUN_TESTS=0 bash scripts/run_apex_law_program.sh truth
```

Then inspect the byte-ledger output:

```bash
grep -E '^(artifact_bytes|artifact_header_bytes|artifact_config_bytes|artifact_summary_bytes|artifact_files_bytes|artifact_windows_bytes|artifact_overrides_bytes|artifact_bridge_segments_bytes|artifact_provenance_bytes|artifact_closure_table_bytes|artifact_total_bytes_accounted|artifact_unaccounted_bytes|recipe_bytes_k8r1|recipe_bytes_minimal_production|recipe_bytes_saved_exact|recipe_ark1s_chars)=' /tmp/*_build.txt
```

The current milestone interpretation is:

* the recipe is already small
* the final object is still carrying a lot of artifact/provenance/truth mass
* the next compression push should focus on a **minimal production artifact**

---

# What the next project phase is

The next phase is **not** mainly “search harder for more knobs.”

It is mainly:

## 1) Split truth artifact vs production artifact

Keep a rich artifact for:

* auditing
* provenance
* replay truth
* report surfaces

But create a much smaller artifact for:

* actual final compressed object storage
* decoder-essential replay only

## 2) Re-encode the current winners in production form

Focus first on the cleanest Genesis1 anchors:

* tracked `bridge_off` program-only cases
* the accepted bridge-aware quick case

## 3) Push Genesis1 toward 92–95%

Only after the production artifact byte floor is measured should we decide how much more body-law optimization is still worth doing.

## 4) Verify on Genesis2, Genesis3, Genesis4, Genesis5

Once Genesis1 is strong enough, the next required step is:

* same artifact family
* same exact replay discipline
* same honest measurement
* no Genesis1-only trick

If the result generalizes to Genesis2–5, then the compression claim becomes much more meaningful.

---

# Future plan: cascading compression

After Genesis1–5 validation, we want to explore what I call **cascading compression**.

By cascading compression, we do **not** mean:

* blind repeated recompression of already-compressed noise
* dictionary tricks
* corpus lookups
* residual-era carry-over disguised as progress

What we **do** mean is:

1. compress chunks or artifacts with the law-program system
2. inspect whether the resulting artifact stream itself has low-dimensional structure
3. compress that artifact stream again **only if** it still has real law-like regularity

So the future cascade experiment is really:

> **Can the compressed object stream itself become another clean cadence object?**

That is why cascading is a **future phase**, not the current one.

First we need:

* the minimal production artifact
* strong Genesis1 numbers
* cross-validation on Genesis2–5

Then we can test:

* how many rounds of chain compression remain profitable
* where the gains saturate
* whether recursive law-on-artifact structure is real or not

The current expectation is that there will be a saturation point.
We do not expect infinite gains.
The goal is to find out whether a **second honest round** is useful.

---

# Speed note

Current speed is still experimental.

On a **2019 MacBook Pro i5**, the law-program path is roughly:

* about **5 minutes for ~4KB of text**

That is slower than a finished codec should be.

But right now we are deliberately prioritizing:

1. compression truth
2. exact replay
3. artifact design
4. structural closure

over speed.

Once we understand the real compression ceiling and the right production artifact shape, we can optimize:

* search scheduling
* execution path
* object encoding
* profiling hotspots
* parallelism
* redundant report/provenance work

So performance work is planned, but **after** compression is pushed as far as honestly possible.

---

# How `arkc` / `arku` runs (Merkle-encoded ARK)

> Example input: `text/TheBookOfGenesis.txt`

K8DNZ encodes data into a **Merkle tree of deterministic node blobs**. Each blob is a self-contained program:

* a compact **timemap**
* a **residual**
* the **recipe + reconstruction params** needed to deterministically reconstruct bytes

## Phase 1: leaves

`arkc` splits the input into fixed-size chunks (`--chunk-bytes`, for example 2048), then compresses each chunk as a leaf blob.

You will see logs like:

* `real_leaves=121 padded_leaves=128 (pow2)`
* `LEAF 1/128 bytes=2048 seed=...`
* `reconstruct ok ...`
* `success: reconstruction matches payload`

## Phase 2: internal nodes

After all leaves are produced, `arkc` builds the Merkle tree bottom-up. Each internal node payload is formed by combining two child blobs into a deterministic parent payload, then compressing that payload into its own node blob.

This continues until the **root blob** is produced.

## Reconstruction

`arku` reconstructs the original file by walking the Merkle-ARK container top-down:

1. start at the root blob
2. reconstruct the root payload
3. recover child blobs
4. continue until leaves
5. reconstruct each leaf chunk in order
6. trim padding and restore original size

---

# How to run example

```bash
cargo build --release

target/release/arkc text/TheBookOfGenesis.txt --out /tmp/genesis_full.arkm --chunk-bytes 2048
target/release/arku /tmp/genesis_full.arkm /tmp/genesis_full.unpacked

cmp -s text/TheBookOfGenesis.txt /tmp/genesis_full.unpacked && echo OK || echo MISMATCH
```

---

# Merkle-style proof / earlier cascade proof

The repo already proved an earlier **Merkle-style cascade compression + decompression** path in the timemap/residual regime. That earlier proof is still important because it established byte-perfect recursive composition.

However, the current project phase is different:

* earlier cascade proof = **timemap + residual era**
* current focus = **program-only / minimal production artifact era**

So the old proof still matters, but the new challenge is tougher and more interesting:

> can a much smaller, much cleaner production object become recursively composable too?

That is the future cascading target.

---

# Core concepts

## Fixed-point turns (no floats)

All phase and time evolution uses integer fixed-point turns.

## Deterministic field sampling

At emission time, we sample a deterministic field model from known state.

## Quant shift as a distribution knob

`quant.shift` moves bin boundaries without changing cadence timing.

## Two output layers

* **PairToken layer**
* **RGBPair layer**

## The “double helix” viewpoint

A reconstruction can be viewed as two interlocking strands:

* **strand 1:** time / index / curve
* **strand 2:** value / patch

The current long-term ambition is to make the first strand dominant enough that the second strand becomes tiny or disappears.

---

# Repo layout (high level)

* `crates/k8dnz-core/` — deterministic cadence engine, field model, recipe, token types
* `crates/k8dnz-cli/` — simulator, encoder/decoder, timemap tools, inspect/analyze tools, law-program tools
* `crates/k8dnz-apextrace/` — apex/field-map structural tools and local frontier experiments
* `text/Genesis1.txt` — canonical sample input used for experiments/tests

---

# Quickstart

## Build

```bash
cargo build
```

## Simulate (pair tokens)

```bash
cargo run -p k8dnz-cli -- sim --emissions 10 --mode pair --fmt jsonl
```

## Simulate (rgbpair)

```bash
cargo run -p k8dnz-cli -- sim --emissions 10 --mode rgbpair --fmt jsonl
```

## Encode Genesis1.txt → .ark

```bash
cargo run -p k8dnz-cli -- encode --in text/Genesis1.txt --out /tmp/genesis1.ark --profile tuned --max-ticks 50000000
```

## Decode .ark → original bytes

```bash
cargo run -p k8dnz-cli -- decode --in /tmp/genesis1.ark --out /tmp/genesis1.decoded.txt --max-ticks 50000000
diff -u text/Genesis1.txt /tmp/genesis1.decoded.txt | head
```

## Inspect .ark + dump ciphertext

```bash
cargo run -p k8dnz-cli -- ark-inspect --in /tmp/genesis1.ark --dump-ciphertext /tmp/genesis1.cipher.bin
```

## Analyze bytes

```bash
cargo run -p k8dnz-cli -- analyze --in /tmp/genesis1.cipher.bin --top 16
cargo run -p k8dnz-cli -- analyze --in text/Genesis1.txt --top 16
```

---

# Roadmap

## Right now

* build a **minimal production artifact**
* remove non-decoder-essential provenance mass
* keep exact replay
* push Genesis1 toward **92%+**
* preserve truthful bridge-aware object behavior

## Next

* verify the same artifact family on:

  * Genesis2
  * Genesis3
  * Genesis4
  * Genesis5

## After that

* test **cascading / chain compression**
* measure how many rounds are actually profitable
* stop once gains saturate

## Later

* optimize speed
* optimize scheduling and search
* improve profiling and parallelism
* harden production artifact ergonomics

---

# License

MIT OR Apache-2.0

```

If you want, paste the next README revision after you merge it and I’ll do one more polish pass for clarity and formatting.
```
