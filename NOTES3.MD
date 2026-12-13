### BEGIN NOTES - DECEMBER 11 2026 

>The following are the carryover notes from the GPT 6.3 Astra Work session - we decided since the math capabilities of ChatGpt have improved substantially since we started work on K8DNZ several months ago we would restart the project with emphasis on being as close to the vision I had as possible, we have also decided to simplify the algorithm and start a fresh branch that is more refined that we can experiment with. 

# K8DNZ | Fixed frustum session handoff

**December 11, 2026 · Vision v1 · Ready for Patch 0 and Patch 1**

## Start here

**The next session should implement a single physical cycle in Rust.** First produce an inspectable trajectory with a correct handoff at the lower rim and a verified landing at the upper rim. The frustum has a fixed shape, position and size. The dots move. The colors move. The geometry stays still.

| Question | Answer |
|---|---|
| Where did we stop? | The design, source review and independent reference calculations are complete. No Rust files were changed, no branch was created and no Cargo test ran in this planning session. |
| What goes first? | Check the actual checkout and its baseline. Implement motion and tests. The first inspection ends at the upper rim before any color logic is needed. |
| First expected result | Ignore equal phases on ticks 32 and 96. Transfer at 128 without a jump. Reach opposite endpoints on the upper diameter at 256. Reject a deliberately tilted landing. |
| Where should it live? | Proposed local branch `vision/fixed-frustum-v1`, preferably in a sibling worktree. Add `k8dnz_core::vision` and later a `vision` binary. Preserve the current engine and its outputs. |
| What stays parked? | ARK1, ARK2, ApexTrace, Genesis fitting, time maps, symbol searches, optimizers, new containers and compression targets. |
| What has the user confirmed? | The cone is fixed. Faithfulness and simplicity take priority. Inward contact points, velocities, climb duration, reset and color equations are testable choices. |

### Paste this into the next session

> Resume K8DNZ using this handoff and the fixed frustum build plan. Begin implementation with Patch 0 and Patch 1. Inspect the actual checkout or latest codebundle, preserve the legacy engine, and implement the smallest deterministic Rust motion model. Use the proposed fixed-v1 recipe as a calibration example. Show the trace at ticks 0, 32, 96, 127, 128, 192, 255 and 256. Test an off-axis rim miss and a missed lower contact. Verify the motion before connecting color, reset and CLI. Use complete files with repository-relative paths and comment-free Bash. Report what actually ran, any differences from the snapshot, and what remains. Keep all compression work parked.

## 1. What carries forward from the vision

The personal descriptions recovered from November 18, 2023 and February 10, 2026 are the basis for the sequence. The latest fixed-shape clarification overrides the earlier wording. Preserve the personal account separately from engineering hypotheses.

1. A black background and a steady, loud, high-frequency hum accompanied the scene. Its function is unknown. Leave audio and any proposed timing coupling out of the first build.
2. A, B and C have equal circumferences. B is the narrow bottom rim of one upright truncated cone. Its wider top rim is already present.
3. One dot moves counterclockwise around A, the other clockwise around C, at unequal steady rates. They circle independently until the timing is right.
4. They line up along an inferred horizontal centerline and leave their circles together. A normal view should omit the line. A diagnostic view may show it.
5. They spiral upward in tandem on opposite sides at a shared rate. The surface carries orderly, shifting waves of color.
6. On the upper centerline the dots stop spiraling, take their local colors and float upward as a pair. Keep A and C identifiable throughout.
7. Timing matters. A small change may yield another pair or no pair at all. Preserve both cases as tests.

The image `VISUAL.jpeg` is a spatial reference showing multiple moments. Render only two active dots. The earlier DNA and data interpretations motivate later research. They supply no additional physics for this prototype.

**Unresolved details** include the precise release positions, actual spacing between rings, direction and duration of the shared climb, whether colors accumulate during travel, and what happens after the pair rises. The reference run makes explicit choices so coding can proceed. Keep them easy to revise after visual review.

## 2. Starting evidence and repository boundaries

The reviewed source is the April 3, 2026 19:30:51 UTC `codebundle.md` snapshot, 232 file sections including 202 Rust files. It does not identify a verified current Git commit. The historical repository is [Y3LLOWVESTS/K8DNZ](https://github.com/Y3LLOWVESTS/K8DNZ). The recorded Mac path was `/Users/mymac/Desktop/K8DNZ`. Verify the live workspace before assuming it matches.

| Source | How to use it |
|---|---|
| `K8DNZ_Vision_Build_Plan.md` or its illustrated PDF | Sections 4–8 define the example, 9–13 cover patches and verification, 14–15 cover the visual comparison and later research. |
| `NOTES.MD` and `VISUAL.jpeg` | Early geometry, timing and color descriptions. Later notes also explain why old artifact-size claims need care. |
| `BLUEPRINT.MD` and `README.md` | Historical compression goals, existing commands and package structure. Their older next actions are parked. |
| `NOTES2.MD` and `TODO2.MD` | The April Time Experiment and its scaffold. Retain for a future comparison. |
| `codebundle.md` | Locate declarations by the exact `## crates/...` headings. Compare them with current source before editing. |

Snapshot SHA-256 for `codebundle.md`

```text
c88a69499a312f9dfc491e8ef78cdd88fa91f3aaec13acf5d86413720fa17c0b
```

### Existing code that matters

Paths below start at `crates/k8dnz-core/src/` unless specified.

| File | Decision and reason |
|---|---|
| `fixed/turn32.rs` and `fixed/math.rs` | Reuse `Turn32(pub u32)`, `ZERO`, `HALF`, wrapping addition/subtraction and `turn32_dist`. The distance helper returns a `Turn32`. Compare its raw value where needed. |
| `signal/token.rs` | Reuse `Rgb::new` and `RgbPairToken { a, c }`. Its `to_bytes()` already returns A.rgb then C.rgb. |
| `dynamics/free_orbit.rs` and `dynamics/engine.rs` | Legacy entry checks mutual phase proximity and starts at A’s phase. Exact physical contact needs two simultaneous point tests. Leave the old implementation untouched. |
| `dynamics/lockstep.rs` and `recipe/defaults.rs` | The old default advances half a turn in 128 ticks. It preserves whichever diameter was selected. Completion checks traversal progress alone. |
| `field/tri_wave.rs` and `signal/rgb_emit.rs` | Legacy triangle values span −32,768 to −1 in this snapshot. Older RGB paths add shared modulation and drift. Keep their reference streams intact. |
| `timeexp/generator.rs` | The snapshot mixes the seed and tick to supply a symbol every tick. This reconstruction emits only after a valid landing. |
| `crates/k8dnz-cli/src/cmd/sim.rs` | Keep all current simulation behavior. A separate binary avoids importing the old palette, parameter search and compression options. |

**Why new starting values matter.** The old default first enters lockstep at tick 1,576 and emits at 1,704 on a tilted diameter. Its A step is 4,307,890 raw units with a greatest common divisor of 2 against 2³². A starts at zero and returns there only at multiples of 2³¹ ticks. At those instants C’s odd step puts it at its initial phase 613,566,756 or half a turn away. Neither equals the required half-turn. The new strict inward contacts are therefore unreachable with those old defaults. This conclusion depends on the chosen contact geometry.

**Past results to keep separate.** The README’s 701-byte Genesis probe, later 1,529-byte standalone ARK1 result with 1,407 override bytes, and small compact ARK2 experiments measured different things. The reviewed compact replay path reads a compressed materialization blob. Keep standalone replay, stored payload size and predictive value as separate questions. No compression result is being claimed for Vision v1.

## 3. Patch 0 · Establish the baseline

From the actual repository root, inspect these before changing files.

```bash
git status --short --branch
git rev-parse HEAD
git worktree list
git branch --list vision/fixed-frustum-v1
rustc --version
cargo --version
cargo metadata --no-deps --format-version 1
```

Check local instructions, package names, library exports, CLI binary discovery, test names and any existing `vision` code. Reuse a matching worktree if one exists. If the branch and target folder are both absent, the proposed local setup is

```bash
git worktree add -b vision/fixed-frustum-v1 ../K8DNZ-vision HEAD && cd ../K8DNZ-vision
```

A worktree from HEAD excludes uncommitted local work and untracked fixtures. Preserve them. If the branch already exists without a worktree, omit `-b` and the final `HEAD`. Never force checkout, delete local changes or rewrite old test hashes. No push, merge or publication is needed.

```bash
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --test cadence_ticks_stable --test golden_stream
cargo test --workspace
```

Record baseline failures by test name. The old count checks expect 993,399 ticks for 256 pairs and 16,335,504 ticks for 4,201 pairs. The second test uses a 4,201-byte `text/Genesis1.txt` fixture. Missing legacy fixtures should be reported separately. New motion tests require no corpus.

If only the Markdown bundle is available, prepare complete paste-ready files against that snapshot. State the source used. A patch against the bundle has no verified Git or Cargo status until tested in a real checkout. Keep all scripting in Bash, with no comments in Bash blocks. Use Rust for implementation. Avoid Python.

## 4. Patch 1 · Implement motion first

### Files for the first coding response

| Repository-relative path | Change |
|---|---|
| `crates/k8dnz-core/src/lib.rs` | Preserve current exports. Add `pub mod vision;` once. |
| `crates/k8dnz-core/src/vision/mod.rs` | Export the recipe, machine, record and event types that actually exist in this patch. |
| `crates/k8dnz-core/src/vision/recipe.rs` | Immutable geometry, fixed-v1 constants, typed inputs and validation. |
| `crates/k8dnz-core/src/vision/dynamics.rs` | Two modes, checked clock, release predicate, local angle conversion, synchronized climb, endpoint check and motion events. Keep helper tests here. |
| `crates/k8dnz-core/tests/vision_cycle.rs` | Public motion assertions with meaningful failure messages showing tick and observed phases. |

Leave field and emission declarations until their files exist. Keep Patch 1 independently compilable. No extra crate, dependency or CLI command is needed for this checkpoint.

### Model constants

The recipe is named `fixed-v1`. The velocity values are positive magnitudes. Apply direction exactly once. A full turn is represented mathematically by `Q = 2^32`, stored in a widened integer for arithmetic. One raw unit is 1/Q turn. `U = Q/256`, `H = Q/2`.

| Quantity | Reference value | Raw value or meaning |
|---|---|---|
| Base radius, upper radius, height | `r = 128, R = 256, Z = 640` | Immutable model coordinates |
| Centers in the base plane | `(−2r,0), (0,0), (+2r,0)` | A, B and C are tangent in this model |
| Zero and orientation | Rightward, counterclockwise positive | Seen from above |
| Unit step U | 1/256 turn | 16,777,216 |
| Initial A, C | H, 0 | 2,147,483,648 and 0 |
| Free A, C | Add 5U, subtract 7U | 83,886,080 and 117,440,512 |
| Lower targets A, C | 0, H | Both inward-facing, same tick |
| Lower window ε | 0 | Exact contact for the public recipe |
| Enter B at A, C | H, 0 | Same physical points under new local coordinates |
| Shared increment | Add 3U | 50,331,648 |
| Separation and climb | H and 128 steps | 1½ revolutions, fixed half-turn apart |
| Clock and seed | Absolute `u64` ticks, `u32` seed | Tick zero is initial state. Seed zero is the reference. |

Use checked counters and explicit wrapping phases. Reject zero velocities, equal free speeds, zero climb duration and invalid geometry. Preserve an internal way to test a positive lock speed that misses the top. Never promote a miss to a valid emission.

### Transition rules

1. **Initial.** Record tick 0, cycle 1 and the two outer positions. No motion has occurred.
2. **Free.** Increment the absolute clock once. Advance A and C. Require `d(A,0) ≤ ε` **and** `d(C,H) ≤ ε` on that tick. Do not remember separate hits on earlier ticks. In the 256-slot example the equations are `5t ≡ 128` and `7t ≡ 128` modulo 256. Both first succeed at 128.
3. **Transfer.** A’s rightmost point is B’s leftmost point at x = −r. C’s leftmost point is B’s rightmost point at x = +r. Record the incoming angles and initialize B’s angles as H and 0. Preserve world position, allow the velocity change, and end the tick at climb step `j = 0`.
4. **Climb.** On each subsequent tick increment the clock once, advance the shared angle L by 3U and increment j. A is at L and C at `L + H` modulo Q. Both use the same j. Derive height `Z × j/N` and section radius `r + (R − r) × j/N`. For this fixture those are `5j` and `128 + j`. Geometry has no clock input.
5. **Landing.** Only at `j = N` accept `L = 0` or `L = H`. The second dot then occupies the opposite endpoint. Otherwise terminate with `RimMiss`. No snapping, extra rotation or waiting. Independently check the condition `N × vL ≡ 0 (mod H)` for a valid recipe.
6. **First inspection.** Patch 1 may yield a terminal `Landed` motion event. Patch 2 attaches a pair to that same event tick and reports `Emit`. The reference CSV shows the final event name. No additional tick is introduced.

Keep one step function for every consumer. A snapshot should preserve the physical state at the reported tick even if the internal next state has already reset. Keep the core integer-only, without π, wall clocks, file I/O or unseeded randomness.

### Read this trace before adding color

The table uses **units of U**. The companion CSV uses raw unsigned 32-bit phase values. Both descriptions at tick 128 belong in one record.

| Tick | A | C | Step j | Expected result |
|---|---:|---:|---:|---|
| 0 | 128 | 0 | — | Outward positions |
| 1 | 133 | 249 | — | Verify C wrapped backward |
| 32 | 32 | 32 | — | Equal local angles, keep orbiting |
| 96 | 96 | 96 | — | Same false alignment |
| 127 | 251 | 135 | — | Still free |
| 128 | 0 → 128 | 128 → 0 | 0 | Exact transfer, no climb advance |
| 129 | 131 | 3 | 1 | First shared step |
| 160 | 224 | 96 | 32 | Radius 160, height 160 |
| 192 | 64 | 192 | 64 | Radius 192, height 320 |
| 224 | 160 | 32 | 96 | Radius 224, height 480 |
| 255 | 253 | 125 | 127 | No early pair |
| 256 | 0 | 128 | 128 | Valid landing, radius 256, height 640 |

**Patch 1 passes** when the trajectory, the contact conversion, every one of the 129 climb positions including entry, and both lower and upper misses are asserted. Inspect the checkpoint before proceeding. Keep going with later patches when the session scope allows.

```bash
cargo test -p k8dnz-core --lib vision
cargo test -p k8dnz-core --test vision_cycle -- --nocapture
```

Check the number of tests actually run. A filtered command that executes zero tests provides no evidence.

## 5. Patch 2 · Surface, emission and reset

Add `crates/k8dnz-core/src/vision/field.rs` and `crates/k8dnz-core/src/vision/emission.rs`. Update the module, machine and cycle tests. Use one pure color function with inputs phase p, climb step j, total steps N, absolute tick t and seed s. Evaluate it independently at the two terminal positions. Intermediate surface samples are available for verification and visualization only.

```text
height_shift = floor(Q × j / (4 × N))
time_shift   = (t mod 4096) × 5 × (Q / 4096)
hue          = (p + height_shift + time_shift + s) mod Q
b            = 128 + floor(127 × j / N)
sector       = floor(6 × hue / Q)
fraction     = (6 × hue) mod Q
up           = floor(b × fraction / Q)
down         = b − up
```

The sector order from zero through five is `(b,up,0)`, `(down,b,0)`, `(0,b,up)`, `(0,down,b)`, `(up,0,b)`, `(b,0,down)`. Widen inputs before products and floor divisions. Use `u128` where helpful. Validate `0 ≤ j ≤ N` and `N > 0`. Keep the six-sector calculation wide until the sector has been extracted.

At a valid landing, emit A.rgb then C.rgb **by identity**, even when A ends on the right. Capture the final state before restoring the free starting phases. Keep absolute time and the emission count. Cycle 2 begins moving at tick 257. The second transfer is at 384 and its emission at 512. No output exists for an ordinary or failed step.

| Pair | Absolute tick | A | C |
|---:|---:|---|---|
| 1 | 256 | `00A0FF` | `FF5F00` |
| 2 | 512 | `FF00C0` | `00FF3F` |
| 3 | 768 | `E0FF00` | `1F00FF` |
| 4 | 1,024 | `00FFFF` | `FF0000` |
| 16 | 4,096 | `80FF00` | `7F00FF` |
| 17 | 4,352 | `00A0FF` | `FF5F00` |

This formula advances the hue by 5/16 turn between landings. The seed-zero example repeats after 16 distinct pairs. The two colors are complementary under this field. Values at opposite points sum channel by channel to b. Quantization can give identical RGB for different seeds. A changed seed alone does not guarantee a changed byte.

## 6. Controls and failure diagnosis

Run these as internal recipe variants. Avoid adding velocity flags to expose test cases. A budget counts all ticks across all cycles, including the final allowed tick.

| Change to the default | Exact expectation | Likely issue if it fails |
|---|---|---|
| Advance both starts by one free step | Transfer 127, emit 255, `00A2FF FF5D00` | Field tied to cycle index or wrong tick order |
| Advance only A by 5U | No contact in the 256-tick free period | Checking mutual distance or caching separate hits |
| Set lock increment to `3U + 1` raw unit | At tick 256 A = 128 raw units, C = H + 128. Terminal miss, no bytes | Height-only completion, rounding or snapping |
| Set lock increment to 2U | One complete turn. A = H, C = 0. Emit `FF5F00 00A0FF` | Accepting only one endpoint or sorting by side |
| Set seed to H | Original angles, same times, colors swap | Seed leaking into the motion |
| Set seed to `4294967295` | First quantized pair still `00A0FF FF5F00` | Unintended signed arithmetic or overflow |
| Allow 255 ticks, request one pair | One transfer, zero bytes, budget outcome | Truncated output reported as success |
| Allow 256 ticks, request one pair | Exactly six bytes, success | Checking the limit too early |

**Boundary tests.** For the diagnostic lower predicate use ε = 1 raw unit and accept `(Q−1,H+1)`. Reject distance 2 on either side. Keep `ε < Q/4`. The public recipe uses exact release. Keep off-axis upper arrival an exact miss.

**Exhaustive small-grid test.** For all A and C starting slots 0–15 and ordered unequal step magnitudes 1–7, scale each input by `Q/16`. Independently find the first t from 1 through 16 with `(a₀ + t × vA) mod 16 = 0` and `(c₀ − t × vC) mod 16 = 8`. Use Euclidean remainders for negative intermediate values. The stepper must agree case by case. There are 10,752 cases, 624 hits and 10,128 misses. Zero represents a real phase, so use a separate value for a missing hit.

## 7. Patch 3 · CLI and proof

Create `crates/k8dnz-cli/src/bin/vision.rs`, `crates/k8dnz-cli/tests/vision_cli.rs` and `docs/vision-v1.md`. Use the existing Clap dependency and core library. Check Cargo auto-discovery. The dedicated binary should not need edits to the old CLI dispatcher.

- `--pairs` defaults to 1 and must be positive. `--max-ticks` defaults to 65,536 and must be positive. `--seed` is a decimal `u32` defaulting to 0.
- `--trace` sends deterministic integer records to stderr. Include tick zero, both incoming and outgoing angles on the transfer record, and terminal angles before reset. Expect 257 state records plus a separate summary for one default cycle.
- Default stdout is one line per pair. `--raw` writes only the six ordered bytes per pair to stdout. Keep diagnostics on stderr. Propagate I/O and flush failures.
- Exit 0 for the full count, 1 for I/O or internal error, 2 for invalid arguments or recipe, 3 for exhausted budget and 4 for a rim miss. Earlier complete pairs can precede a failure. Check the exit code as well as length.

Expected stdout from the first default cycle

```text
pair=1 tick=256 a=00A0FF c=FF5F00
```

### After the binary exists

The following Bash check uses the usual Mac host target layout. If the Cargo target directory is customized, use the directory shown by `cargo metadata`. Run from the repository root.

```bash
(
set -euo pipefail
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --lib vision
cargo test -p k8dnz-core --test vision_cycle
cargo test -p k8dnz-cli --test vision_cli
cargo test -p k8dnz-core --test cadence_ticks_stable --test golden_stream
cargo build -p k8dnz-cli --bin vision
cargo build --release -p k8dnz-cli --bin vision
target_dir=${CARGO_TARGET_DIR:-target}
proof=$(mktemp -d)
mkdir "$proof/debug" "$proof/release"
cp "$target_dir/debug/vision" "$proof/debug/"
cp "$target_dir/release/vision" "$proof/release/"
cd "$proof"
(cd debug && ./vision --pairs 16 --raw) > debug.bin
(cd release && ./vision --pairs 16 --seed 0 --raw --trace) > release.bin 2> trace.txt
cmp debug.bin release.bin
test "$(wc -c < debug.bin)" -eq 96
expected=e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
test "$(shasum -a 256 debug.bin | cut -d ' ' -f 1)" = "$expected"
status_code=0
(cd release && ./vision --max-ticks 255 --raw) > short.bin || status_code=$?
test "$status_code" -eq 3
test ! -s short.bin
(cd release && ./vision --max-ticks 256 --raw) > first.bin
test "$(wc -c < first.bin)" -eq 6
head -c 6 debug.bin > prefix.bin
cmp prefix.bin first.bin
(cd release && ./vision --trace) > pair.txt 2> cycle.txt
test "$(cat pair.txt)" = "pair=1 tick=256 a=00A0FF c=FF5F00"
printf 'Verified in %s\n' "$proof"
)
```

Also compare the same binary with tracing on and off. Test zero and out-of-range arguments, a failed writer, checked clock overflow and a multi-pair budget shortfall. Re-run `cargo test --workspace` against the baseline. Review the changed paths and new untracked files. Keep old streams and fixtures unchanged.

## 8. Reference material included in the optional ZIP

These files contain expected results computed independently of the planned Rust implementation. Use them on the test side only. The production simulator must run with no fixture, target, original text or data lookup. The Markdown handoff is self-contained if the archive is unavailable.

| Path | Contents |
|---|---|
| `context/K8DNZ_Vision_Build_Plan.md` | Earlier full implementation plan, preserved as written |
| `context/VISUAL.jpeg` | Unmodified private visual reference |
| `reference/cycle.csv` | 257 records, ticks 0–256. Phases are raw turn units. Contact columns are populated only on tick 128. The sole emitted pair is on tick 256. |
| `reference/surface.csv` | 129 diagnostic wall readings, including the base and top. Intermediate readings produce no output. |
| `reference/controls.csv` | Eight configurations with explicit starting angles, speed, seed, tick budget and expected outcome |
| `reference/grid16.csv` | All 10,752 small-grid cases in slot units. An empty first tick means no contact in a full period. |
| `reference/pairs.csv` | Seventeen pairs including the first repeat, with transfer and landing times |
| `reference/first16.bin` | The 96 raw expected bytes in A–C order. SHA-256 is in the Bash check. |
| `SHA256SUMS` | Integrity checks for the handoff, context and reference files |

After extracting, run this in the directory containing `SHA256SUMS`.

```bash
shasum -a 256 -c SHA256SUMS
```

CSV labels are for comparison. The CLI may format its trace differently. Compare the actual values. Keep hex RGB columns as text to preserve leading zeros. Keep personal reference material out of public commits.

## 9. Patch 4 · Review and record the next decision

Once the trace is correct, compare still frames at ticks 0, 32, 96, 127, 128, 160, 192, 224, 255 and 256. Use a plan view for the release and a fixed oblique view for the climb. Shade a stationary mesh from the same Rust field. Render the pair floating up after landing without advancing the engine or changing its colors. Any floating-point projection and configurable π or tau belong exclusively to the viewer.

Ask which positions, direction, pitch, color behavior or departure differ from the remembered scene. Record uncertainty. Revisit one assumption at a time and version any deliberate changes to the calibration vectors. The numerical checks establish agreement with the model. Personal confirmation establishes whether the interpretation is close.

If compression research resumes later, consume real emissions separately from ticks. Include every seed, schedule, recipe, correction and header byte in size measurements. A standalone decoder must work with the source absent.

### End-of-session record to fill in

| Record | What to capture |
|---|---|
| Starting state | Worktree, branch, HEAD, Rust and Cargo versions, snapshot differences, baseline failures |
| Work delivered | Patch numbers, exact paths and any changes to assumptions |
| Evidence | Actual commands, counts, failures, first transfer and landing, first RGB pair, output length and hash when available |
| Fidelity | What was visually checked, what the user corrected and what remains provisional |
| Resume point | First unfinished test or patch and the exact command to run next |

**Immediate objective for the next session** — Get a correct transfer at tick 128, a verified landing at tick 256 and two convincing failure cases. Everything else builds on those checks.


### END NOTES

### BEGIN NOTES - DECEMBER 12 2026 AM

# K8DNZ / Cadence Algorithm — Comprehensive session carryover

**Session:** December 12, 2026 (local session ending at approximately 21:32 Central)

**Status:** Fixed-frustum reference accepted by the user; mathematical patches M1–M4 verified.

**Next task:** M5 — exact information capacity, shared-seed sequence inversion, and representation accounting.

**Audience:** Stevan and the assistant or developer resuming the project in a later session.

**Purpose:** Preserve enough design, mathematics, interfaces, evidence, operating instructions and next steps to resume without repeating already completed work.

**Authority:** This handoff supersedes the December 11 handoff's next-action instructions. It does not replace the original account or the live source tree.

---

## 0. Read this first

### 0.1 Executive status

- Project name: K8DNZ.
- Mechanism name: Cadence Algorithm.
- Current implementation language: Rust.
- Current model identifier: `fixed-v1`.
- Current local root: `/Users/mymac/Desktop/K8DNZ`.
- Current work is isolated in the `vision` module of the existing core crate.
- The independent standalone simulator is the `vision` binary in the existing CLI crate.
- No new crates or third-party dependencies were introduced for the reconstruction or mathematical patches.
- No Git/GitHub commands are to be used in the next session unless Stevan explicitly changes that instruction.
- The user's earlier desire to isolate work on a branch was superseded by the later instruction to work locally without Git commands.
- No Python; use Rust for implementation and Bash for scripts.
- Bash blocks intended for the user's Terminal must contain no comments.
- Prefer complete paste-ready files with repository-relative paths.
- Keep the implementation as small as practical; tests can be larger than production logic.
- Preserve the older engine, CLI, ARK, ApexTrace, lane experiments, Genesis work and timemap experiments.
- Do not resume compression optimization yet.
- Do not change the accepted reference geometry or color field merely to improve output variety.
- The user accepted the vision reconstruction and chose to move into mathematical discovery.
- The dedicated Rust-trace-driven visual renderer (original Patch 4) remains deferred, not implemented or formally verified.
- M1 solved exact simultaneous lower contact.
- M2 solved the forward trajectory and indexed emission equations.
- M3 established recurrence, symmetry, collision multiplicities and full current alphabet coverage.
- M4 inverted individual color pairs into matching emission indices and modular seed intervals.
- M5 has been planned but has not been implemented.
- M6 verification and performance benchmarking remains pending.
- Current evidence supports a deterministic geometric sequence generator, not an established general-purpose compression algorithm.

### 0.2 Latest verified numbers

| Measure | Result |
|---|---:|
| Distinct targeted tests after M4 | 78 passed, 0 failed |
| Test executions in latest log (M4 repeated) | 87 passed, 0 failed |
| Vision unit tests after M4 | 56 passed |
| Vision integration tests | 8 passed |
| CLI unit tests | 2 passed |
| CLI integration tests | 9 passed |
| Selected legacy regressions | 3 passed |
| M1 exhaustive reduced-grid cases | 65,536 |
| M1 comparisons with motion engine | 10,752 |
| M2 generalized recipe comparisons | 21,504 |
| M2 reference advancing record comparisons | 21,760 |
| M3 recipe/seed period cases | 65 |
| M4 inverse target queries | 198,900 |
| M4 matching indices checked | 81,910 |
| M4 seed interval cases | 6,120 |
| M4 complete canonical ranks | 1,530 |
| New dependencies | 0 |

These are different kinds of evidence, not interchangeable independent test counts.

The last complete workspace regression was after Patch 3: 276 successful test executions across the workspace, zero failed.

That number is not a current M4 workspace total.

The M4 terminal log contains targeted runs only.

### 0.3 Paste this into a new session

> Resume K8DNZ using `K8DNZ_CARRYOVER_2026-12-12.md` and the latest local codebundle if available. The fixed-v1 vision reconstruction is accepted; M1–M4 are verified, with 78 targeted tests passing. Do not repeat the reconstruction or alter the legacy engine. No Git/GitHub commands, Python, new dependencies, or premature compression optimization. Begin M5 with exact joint seed interval intersection and sequence-capacity mathematics, using the existing forward/inverse functions and reference simulator. Review the latest actual source before changing anything. Keep patches small and provide full paste-ready Rust files with repository-relative paths. Use comment-free Bash. Separate mathematical deductions, proposed experiments and actual verified results. Count all stored bits and test exact reconstruction. Preserve fixed-v1 and the golden streams. The dedicated visual renderer is deferred by user preference, not completed.

### 0.4 Recommended reading order

1. Sections 1–4: source authority, scope, geometry and event model.
2. Sections 5–7: field, reference vectors, runtime interfaces.
3. Sections 8–11: mathematical patches and exact algorithms.
4. Sections 12–14: operational commands and verification evidence.
5. Sections 15–20: next-session M5 plan, capacity deduction, test strategy, M6 and later work.
6. Appendices: archived source, test inventory and selected actual terminal evidence.

### 0.5 Evidence labels used throughout

- **Confirmed account:** user-described vision or later explicit clarification.
- **Model choice:** provisional mathematical engineering decision.
- **Verified:** backed by an observed terminal result or directly inspected archived source.
- **Deduction:** follows mathematically from specified assumptions; may not yet have a dedicated Rust test.
- **Proposed:** future implementation or experiment, not completed.
- **Historical:** prior research retained for context, not evidence about the new mechanism.

Do not promote a proposed feature to implemented status merely because its algorithm is straightforward.

Do not treat code supplied in a previous answer as a byte-for-byte record of the live repository.

---

## 1. Sources and authority

### 1.1 Primary source inventory

| Source | Role |
|---|---|
| `VISUAL.jpeg` | Original spatial reference; depicts several moments together |
| `NOTES.MD` | Historical account, older experiments, extensive research notes |
| `BLUEPRINT.MD` | Earlier architectural and compression intent |
| `README.md` | Historical project overview and commands |
| `NOTES2.MD` | Time Experiment context |
| `TODO2.MD` | Earlier timemap research plan |
| `UPDATED_BUILDPLAN.MD` | December 11 fixed-frustum design and original patch sequence |
| `UPDATED_BUILDPLAN(1).MD` | Duplicate copy of the updated plan |
| `Pasted text(1).txt` | December 11 handoff, now superseded for next action |
| `codebundle.md` | Session-start source bundle |
| `codebundle(1).md` | Post-Patch-2 source bundle, generated 2026-12-12T19:46:31Z |
| `Pasted text(2).txt` | Patch 3 terminal A, targeted tests and reference streams |
| `Pasted text (2).txt` | Patch 3 terminal B, executable proof and workspace tests |
| `Pasted text(3).txt` | M1 terminal results |
| `Pasted text(4).txt` | M2 terminal results |
| `Pasted text(5).txt` | M3 terminal results |
| `Pasted text(6).txt` | M4 terminal results, latest evidence |

The spaces in the two Patch 3 log filenames distinguish separate attachments.

The earlier April source snapshot cited in the December 11 design is historical; do not confuse it with the December 12 bundle.

### 1.2 Source priority

1. The user's most recent explicit instructions and corrections.
2. The original user-described mechanism, preserving uncertainty.
3. Actual live Rust source and terminal output when supplied.
4. Current-session mathematical derivations and verified tests.
5. Updated build plan and prior carryover notes for historical design context.
6. Older experimental code and documentation for comparison only.

When a conflict arises, explain it rather than silently reconciling different experimental models.

The live workspace is the source of truth for file contents.

The original plan proposed Git isolation; the user later explicitly suspended Git operations.

The original plan required a visual acceptance gate; the user accepted the reconstruction and elected to defer the dedicated renderer.

### 1.3 Snapshot identification

The reviewed December 12 pre-vision bundle contains 238 file sections.

The post-Patch-2 bundle contains 244 file sections.

The earlier source comparison found six added files, zero removed files, and one changed preexisting section: the core library export.

The remaining 237 preexisting sections were identical within the scope of the bundle comparison.

That audit did not establish a Git commit identity or prove that omitted files were unchanged.

The later CLI and M1–M4 code were supplied in the conversation and compiled locally, but no post-M4 complete source bundle is present among the materials used for this handoff.

Use the next-session source audit to confirm current formatting, exact declarations and any user edits.

SHA-256 of available sources:

```text
UPDATED_BUILDPLAN.MD
273306fbb1f7019e75654cfd023e5634c86ff1459b566dcf5034a567e8cf813a

codebundle.md
20b6213ea395bbd28e966a267dd259947764ac5919115d9ca8c8d787d1a4103a

codebundle(1).md
3e2ec256bfa36f98273d01034d6f54b2f577e4be19a356ea819703e9607ce5a6

Pasted text(6).txt
0ae47e62d9467b7c0bcfaed79fb3fda84bc7614069d010ce93211e9b292139ab
```

These identify available source artifacts, not the output stream checksum or a Git commit.

### 1.4 User workflow and constraints

The user works locally in Terminal/VS Code on a MacBook Pro (Intel Mac, recorded Rust and Cargo 1.96.1 earlier in the session).

Provide exact paths and complete new source files.

For existing files, make the smallest necessary edit and state whether the user should replace a file or append a line.

Use no Git commands until explicitly authorized again.

Use no Python in project work.

Use Bash with no inline shell comments.

Avoid `set -e` in an interactive shell; a previous terminal session closed after a failure.

If a fail-fast multi-command procedure is needed, run it inside `bash <<'BASH'` so it does not exit the parent Zsh session.

Do not ask the user to regenerate a known-good golden fixture merely to get a passing test.

Do not require an internet connection or target corpus for the new mechanism.

Keep diagnostics on stderr and raw binary output on stdout.

Do not promise external validation that has not been performed.

---

## 2. The original vision and what the prototype models

### 2.1 Confirmed description

The user's description is the motivation for this project. Engineering verification evaluates the chosen mathematical reconstruction, not the origin or meaning of the experience.

- The background is black.
- A loud, steady, high-pitched hum accompanied the scene.
- The hum's function remains unknown.
- Three equal-circumference circles are arranged A, B and C from left to right.
- B is the small lower rim of an upright truncated cone.
- The cone is stationary and fixed in shape, position and dimensions.
- Dot A orbits its ring counterclockwise.
- Dot C orbits its ring clockwise.
- Their steady angular speeds differ.
- They move independently before the correct moment of alignment.
- A horizontal centerline is inferred from their motion.
- They reach the relevant positions together.
- Both transition to the frustum together.
- They spiral upward at the same angular speed, height and pitch.
- They remain on opposite sides throughout ascent.
- The frustum carries orderly, changing colors.
- They reach the upper horizontal centerline together.
- They acquire their respective local colors.
- In the account the dots depart upward together.
- Incorrect timing can produce another color pair or no emission.

### 2.2 What is not confirmed by the account

The exact spacing of the circles is not known.

Tangency is an engineering choice.

The exact release angles are inferred rather than given numerically.

The starting phases and rates are calibration choices.

The exact climb direction is a modeling choice.

The pitch and number of turns in the climb are calibration choices.

The exact dimensions and height-to-radius ratio are illustrative.

The field equation is a proposed traveling hue wave.

The colors are sampled at arrival, not accumulated over the full trajectory.

Whether the original path should accumulate color is unresolved but not a requirement for current v1.

The restart after a pair leaves is a provisional model, not a claimed detail from the account.

The hum is not modeled as a clock, audio stream, oscillator or modulation source.

The tick duration is abstract; no seconds-to-ticks mapping is required in the core.

The original image combines moments; it is not a demand for extra simultaneous active dots.

No interpretation relating the vision to DNA, cosmology or divine intent is a proven mathematical conclusion.

### 2.3 Acceptance and deferred work

The user said: "I think we nailed the vision lets move on to the next part".

This establishes acceptance of the reconstructed interpretation for the purpose of continued research.

It does not establish that every provisional parameter is the uniquely correct interpretation.

It also does not establish a completed renderer, acoustic model, physical force law or visual comparison of actual Rust traces.

Retain the original renderer plan for future optional work:

- Draw the stationary frustum with fixed mesh geometry.
- Draw A and C at their recorded positions, not independently simulated positions.
- Use a black background.
- Keep exactly two active dots.
- Hide centerline diagnostics by default.
- Allow playback, pause and stepping through actual ticks.
- Render the changing field from sampled Rust data.
- Preserve A/C identities and exact opposite-side relation.
- Show emitted colors only when an actual emission event occurs.
- Keep rendering trigonometry outside the core.
- Use configurable tau/pi for visualization only.
- Do not require renderer completion before M5 unless the user changes priorities.

---

## 3. Architecture and preserved boundaries

### 3.1 Workspace

The existing workspace contains `k8dnz-core`, `k8dnz-cli` and `k8dnz-apextrace`.

The new model lives in the existing core crate, not a separate workspace or repository.

The CLI binary uses existing Cargo auto-discovery for `src/bin/vision.rs`.

The existing CLI manifest has Clap, anyhow, crc32fast, zstd, tempfile and local crate dependencies.

No new dependency was needed for the vision binary.

The `tempfile` dependency already exists and is used by executable tests.

No change to the existing CLI main command enum was needed.

No new recipe file format was introduced.

The old `.k8r` format and existing legacy defaults retain their prior meanings.

### 3.2 Expected current paths (confirm against live checkout)

```text
K8DNZ/
  Cargo.toml
  crates/
    k8dnz-core/
      src/
        lib.rs
        fixed/
          turn32.rs
          math.rs
        signal/
          token.rs
        vision/
          mod.rs
          recipe.rs
          dynamics.rs
          field.rs
          emission.rs
          math/
            mod.rs
            alignment.rs
            closed_form.rs
            period.rs
            inverse.rs
      tests/
        vision_cycle.rs
        cadence_ticks_stable.rs
        golden_stream.rs
    k8dnz-cli/
      src/bin/vision.rs
      tests/vision_cli.rs
    k8dnz-apextrace/
      ... preserved ...
  docs/
    vision-v1.md
```

The expected M5 addition is `crates/k8dnz-core/src/vision/math/capacity.rs`.

Do not create it until M5 implementation begins.

The exact current contents of `docs/vision-v1.md` have not been independently inspected after the user applied the CLI patch.

### 3.3 Responsibility by module

`recipe.rs`: immutable parameters, fixed geometry, validation, typed errors.

`dynamics.rs`: sequential reference state machine; authoritative event transition contract.

`field.rs`: pure integer surface sampler; no external state.

`emission.rs`: independent A and C sampling into ordered RGB pair.

`math/alignment.rs`: solve modular contact equations; no state mutation.

`math/closed_form.rs`: exact random-access trajectory and emission queries.

`math/period.rs`: analyze finite hue/RGB recurrence and pair multiplicity.

`math/inverse.rs`: canonical pair ranks, inverse emission indices, inverse seed intervals.

`math/capacity.rs` (proposed): joint seed constraints and sequence-capacity analysis.

`src/bin/vision.rs`: standalone sequential simulator and streaming output.

`vision_cycle.rs`: end-to-end core trajectory and emission tests.

`vision_cli.rs`: subprocess tests in fresh directories.

### 3.4 Architectural invariants

The mathematical modules must not mutate the original simulator.

The original simulator is a useful comparison oracle for motion.

The closed-form model reuses the same field sampler by design.

Agreement of the two engines does not independently prove the color formula itself.

Field boundaries and expected colors must be checked against separate arithmetic or fixtures.

No clock dependence beyond the explicit tick parameter.

No filesystem lookups in the new core.

No hidden use of target data to choose or generate a color.

No random input source beyond the explicit seed (which is a deterministic phase offset).

No input-dependent changes to the accepted reference field without a separate proposed model version.

No additional optimizer or codec container until mathematical capacity is understood.

### 3.5 Historical areas to leave untouched

Legacy `dynamics/free_orbit.rs` uses mutual phase proximity rather than two specific world-space contact points.

Legacy `dynamics/engine.rs` has a different transition and reset contract.

Legacy `dynamics/lockstep.rs` progresses to a final traversal value without the new exact upper-diameter gate.

Legacy `field/tri_wave.rs` has a different quantized wave definition.

Legacy `signal/rgb_emit.rs` uses modulation not equivalent to sampling two local surface positions.

The earlier orbexp work is not the current exact dual-target solver.

The earlier timeexp generator emits on ticks independently of the new physical event model.

ApexTrace, ARK, lanes, Genesis fitting, Merkle experiments and timemaps remain historical research paths.

The December 11 plan records a legacy first lock at 1,576 and first emission at 1,704 on a tilted diameter.

Those values characterize an older model and must not be expected from `fixed-v1`.

The older 701-byte Genesis probe and 1,529-byte ARK1 artifact (with 1,407 override bytes) are different experiments.

They cannot be cited as compression results for the new Cadence mechanism.

The old compact replay path may include stored materialization; standalone decoding and prediction must be measured separately.

---

## 4. Exact geometry, turns and motion

### 4.1 Fixed-point conventions

Use `Turn32(pub u32)` from `crate::fixed::turn32`.

Let `Q = 2^32 = 4,294,967,296` raw integer units per revolution.

Let `H = Q/2 = 2,147,483,648 = 0x80000000`.

Let `U = Q/256 = 16,777,216 = 0x01000000`.

Zero is the right-hand direction in a top-down view.

A quarter-turn is the upward direction in that view.

Positive turns are counterclockwise in the defined coordinate frame.

`Turn32::ZERO` and `Turn32::HALF` are the exact special phases.

Addition/subtraction are wrapping modulo Q.

C's velocity is stored as a positive magnitude and subtracted in free orbit.

Use explicit wrapping arithmetic for raw phase updates.

Use `u64` to hold Q and periods that can equal Q.

Do not represent Q itself in a `u32`.

Use checked `u64` operations for absolute clock and emission index multiplication.

Use `u128` for the existing field's bounded intermediate products.

No floating-point calculations, trigonometry or pi in core logic.

### 4.2 Geometry

| Constant | Reference value |
|---|---:|
| Common radius r of A/B/C | 128 |
| Upper rim radius R | 256 |
| Frustum height Z | 640 |
| A center x | -256 |
| B center x | 0 |
| C center x | +256 |
| Base center y | 0 |
| Base height | 0 |
| Climb steps N | 128 |

Centers in general: `[-2r, 0, 2r]`.

The three equal circles are tangent under this convention.

The lower contact on A is local phase zero.

The lower contact on C is local phase half a turn.

At transfer A occupies world x = -r.

At transfer C occupies world x = +r.

The central frustum uses B as its angular origin.

A's new B-local phase is H.

C's new B-local phase is zero.

A and C have changed local coordinate origins, not world positions.

Instantaneous change in angular velocity and direction is allowed at transfer.

No physical force, inertia or acceleration law is claimed.

### 4.3 Exact cross sections

For completed climb step j, with 0 <= j <= N:

```text
radius_num = r * (N - j) + R * j
height_num = Z * j
denominator = N
radius = radius_num / denominator
height = height_num / denominator
```

`Geometry::section(j, n)` returns `Option<Section>`.

`Section` stores two `u64` numerators and one `u32` denominator.

Ratios remain exact; do not round early.

No time argument is used in the geometry function.

For the reference recipe: radius = 128 + j; height = 5j.

At j=0: radius 128, height 0.

At j=64: radius 192, height 320.

At j=128: radius 256, height 640.

For a fractional example j=1, N=3: radius_num=512, height_num=640, denominator=3.

This fractional section is tested.

The geometry remains fixed when seed, time or color changes.

### 4.4 Reference recipe

```text
ID = fixed-v1
geometry = (128, 256, 640)
a0 = H
c0 = 0
v_a = 5U = 83,886,080
v_c = 7U = 117,440,512
v_l = 3U = 50,331,648
climb_steps = 128
contact epsilon = 0
```

A free phase at local tick t: `(a0 + v_a*t) mod Q`.

C free phase at local tick t: `(c0 - v_c*t) mod Q`.

The initial state is recorded at tick zero, cycle 1.

The machine moves before checking contact.

Initial contact alone does not trigger immediate transfer at tick zero.

The first candidate contact tick is strictly positive.

### 4.5 Lower contact

Both predicates must hold at the same tick:

```text
A_local == 0
C_local == H
```

The underlying distance helper supports a small epsilon, but the fixed model uses zero.

The private helper rejects epsilon >= Q/4.

Mutual local phase equality is neither necessary nor sufficient for world-space lower contact.

Ticks 32 and 96 in the reference example are deliberately false equal-phase alignments.

At tick 128 both inward endpoints are reached simultaneously.

Record a single `Transfer` event with incoming A=0 and C=H.

The observable record at that same tick uses B-local A=H and C=0, climb step 0.

There is no additional climb increment on the transfer tick.

### 4.6 Lockstep ascent

Let F be the lower contact tick within a cycle.

Let j=t-F for local ticks during climb.

The shared A phase is `(H + v_l*j) mod Q`.

C phase is `(A+H) mod Q`.

The two dots have exactly the same j and height.

Their angular separation is exactly H throughout climb.

A single shared angular state prevents relative drift.

The reference climb covers 384/256 = 1.5 turns.

Both dots move at +3U per climb tick.

The increase in radius reflects a higher cross section of an unchanged cone.

It does not mean that the cone grows with time.

### 4.7 Upper rim

At j=N the landing is valid only if A is exactly zero or H.

C is then at the opposite endpoint automatically.

The generalized condition is `N*v_l ≡ 0 (mod H)`.

The chosen reference lands A=0, C=H.

A valid alternate orientation lands A=H, C=0.

An off-axis landing is terminal `RimMiss`.

No RGB pair is emitted on a rim miss.

The next attempted step returns `VisionError::Finished`.

### 4.8 Reset and record semantics

On a successful arrival, sample both colors at the absolute tick.

Record exactly one `Emit { pair }` event at the landing.

Increment the successful emission count.

Reset the internal state to the recipe's original free phases.

Do not reset the absolute tick counter.

Do not reset the seed.

The landing record remains available through `snapshot()` after reset.

The next `step()` advances from the reset free phases.

There is no extra reset tick or second initial record.

A consumer must process emission events returned by new steps, not repeatedly consume snapshots.

The visual departure beyond the upper rim is not separately modeled in v1.

The reset is an engineering decision, not an original-vision claim.

### 4.9 Reference trajectory in units of U

| Tick | Stage/event | A | C | j |
|---:|---|---:|---:|---:|
| 0 | Free/Initial | 128 | 0 | — |
| 1 | Free/Advance | 133 | 249 | — |
| 32 | Free/Advance; equal phases rejected | 32 | 32 | — |
| 96 | Free/Advance; equal phases rejected | 96 | 96 | — |
| 127 | Free/Advance | 251 | 135 | — |
| 128 | Climb/Transfer | 128 | 0 | 0 |
| 129 | Climb/Advance | 131 | 3 | 1 |
| 160 | Climb/Advance | 224 | 96 | 32 |
| 192 | Climb/Advance | 64 | 192 | 64 |
| 224 | Climb/Advance | 160 | 32 | 96 |
| 255 | Climb/Advance | 253 | 125 | 127 |
| 256 | Climb/Emit | 0 | 128 | 128 |
| 257 | Cycle 2 Free/Advance | 133 | 249 | — |

At transfer the incoming phases in the event differ from the observable B-local phases.

At tick 257, the actual raw phases are 2,231,369,728 and 4,177,526,784.

The first complete cycle is 256 ticks.

One successful cycle yields one ordered color pair.

---

## 5. The deterministic surface field

### 5.1 Formula and units

The source is `crates/k8dnz-core/src/vision/field.rs`.

The sampler is a pure function of phase, climb fraction, absolute tick and seed.

It rejects N=0 or j>N.

The raw hue is computed exactly as follows:

```text
Q = 2^32
TIME_PERIOD = 4096
TIME_SPEED = 5
height_shift = floor(Q*j/(4*N))
time_shift = (tick mod 4096)*5*(Q/4096)
hue = (phase + height_shift + time_shift + seed) mod Q
brightness = 128 + floor(127*j/N)
scaled = 6*hue
sector = floor(scaled/Q)
fraction = scaled mod Q
up = floor(brightness*fraction/Q)
down = brightness-up
```

The time shift is reduced modulo Q as part of the hue sum.

The seed is a raw 32-bit additive phase shift, not a random-number generator seed in the usual sense.

The field completes five hue revolutions in 4,096 ticks.

The temporal phase increment per tick is 5,242,880 raw units.

The field changes with phase, height and time.

At the lower rim brightness is 128.

At the upper rim brightness is 255.

At the upper rim the height shift is exactly Q/4 regardless of N.

The continuous conceptual field is sampled and quantized in integer arithmetic.

It is not a floating-point HSV library.

### 5.2 RGB sectors

Let b be brightness, u be up and d be down.

| Sector | RGB |
|---:|---|
| 0 | (b,u,0) |
| 1 | (d,b,0) |
| 2 | (0,b,u) |
| 3 | (0,d,b) |
| 4 | (u,0,b) |
| 5 | (b,0,d) |

The fractional ramp never reaches `up=b` within a single sector.

The next sector owns its boundary vertex.

Adjacent boundary samples may differ by one channel unit because of integer quantization.

That is expected, not a discontinuity in geometry.

At opposite phases all channel sums equal brightness.

At the top they satisfy `A.r+C.r=255`, `A.g+C.g=255`, `A.b+C.b=255`.

This complementarity follows from this field choice.

It is not an inherent necessity of the original frustum geometry.

### 5.3 Field reference samples

At phase zero, seed zero, tick zero, N=128:

- j=0 gives `(128,0,0)`.
- j=64 gives `(191,143,0)`.
- j=128 gives `(128,255,0)`.

At the six canonical sector boundaries on the lower rim:

- Red `(128,0,0)`.
- Yellow `(128,128,0)`.
- Green `(0,128,0)`.
- Cyan `(0,128,128)`.
- Blue `(0,0,128)`.
- Magenta `(128,0,128)`.

A raw hue immediately before zero gives `(128,0,1)` at lower brightness.

The next hue zero gives `(128,0,0)`.

The field period is exact even near the supported u64 clock boundary.

### 5.4 Pair encoding

Reuse existing `Rgb` and `RgbPairToken`.

`Rgb::new(r,g,b)` accepts three `u8` channels.

The pair has fields `a: Rgb`, `c: Rgb`.

`to_bytes()` returns `[A.r,A.g,A.b,C.r,C.g,C.b]`.

Preserve dot order even when colors reverse.

The pair is not sorted or normalized by hue.

The six bytes are the physical output representation, not six independent bytes of entropy.

The sample function reads the field twice, once for each phase at the same j, N, tick and seed.

No target file, external palette table or shared post-sampling color modulation is used.

---

## 6. Reference output vectors and controlled variations

### 6.1 First 17 pairs, seed zero

| Emission | Tick | A | C | Combined bytes (hex) |
|---:|---:|---|---|---|
| 1 | 256 | 00A0FF | FF5F00 | 00A0FFFF5F00 |
| 2 | 512 | FF00C0 | 00FF3F | FF00C000FF3F |
| 3 | 768 | E0FF00 | 1F00FF | E0FF001F00FF |
| 4 | 1024 | 00FFFF | FF0000 | 00FFFFFF0000 |
| 5 | 1280 | DF00FF | 20FF00 | DF00FF20FF00 |
| 6 | 1536 | FFBF00 | 0040FF | FFBF000040FF |
| 7 | 1792 | 00FF9F | FF0060 | 00FF9FFF0060 |
| 8 | 2048 | 7F00FF | 80FF00 | 7F00FF80FF00 |
| 9 | 2304 | FF5F00 | 00A0FF | FF5F0000A0FF |
| 10 | 2560 | 00FF3F | FF00C0 | 00FF3FFF00C0 |
| 11 | 2816 | 1F00FF | E0FF00 | 1F00FFE0FF00 |
| 12 | 3072 | FF0000 | 00FFFF | FF000000FFFF |
| 13 | 3328 | 20FF00 | DF00FF | 20FF00DF00FF |
| 14 | 3584 | 0040FF | FFBF00 | 0040FFFFBF00 |
| 15 | 3840 | FF0060 | 00FF9F | FF006000FF9F |
| 16 | 4096 | 80FF00 | 7F00FF | 80FF007F00FF |
| 17 | 4352 | 00A0FF | FF5F00 | 00A0FFFF5F00 |

The first sixteen pairs form a 96-byte binary reference stream.

SHA-256:

```text
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
```

This was independently derived, matched against the actual local stream and checked in the clean-directory debug/release proof.

The seventeenth pair repeats the first.

The ninth pair swaps the first.

### 6.2 Exact controls

**Shift A only:** advance a0 by v_a while leaving c0 unchanged.

A now reaches its contact at 127, C at 128; no simultaneous contact during the joint orbital period.

The orbit repeats; it will never transfer under the fixed phases and speeds.

**Shift both:** advance a0 by v_a and retreat c0 by v_c.

Lower contact occurs at 127.

Upper landing occurs at 255.

The geometric landing phase is unchanged.

The first pair changes to `00A2FF FF5D00`.

This distinguishes temporal sensitivity from geometric sensitivity.

**Off-axis climb:** set `v_l = 3U+1`.

After 128 steps A lands at raw phase 128 rather than zero.

C lands at H+128.

The rim event is a miss and emissions remain zero.

The raw angular discrepancy is approximately 0.00001073 degrees (display-only conversion).

The model detects the integer discrepancy exactly.

**Swapped valid climb:** set `v_l = 2U`.

The landing is at A=H and C=0.

The first pair is `FF5F00 00A0FF`.

This is a valid upper diameter orientation, not a miss.

**Seed half-turn:** add H to seed while preserving all motion parameters.

All trajectories and event times remain unchanged.

Every emitted pair has its ordered colors reversed.

**Seed maximum:** seed 4,294,967,295 reproduces the same first reference pair as seed zero because the hue difference falls within the same quantization interval.

This does not imply all sequences for these two seeds are identical without further analysis.

---

## 7. Runtime and API contracts

### 7.1 Base core public exports

`k8dnz_core::vision` exports `VisionMachine`, `VisionRecipe`, `Geometry`, `Section`, `VisionError`, `Stage`, `MotionEvent`, `TickRecord` and `color_at`.

It also exposes `pub mod math;` after M1.

The underlying `recipe`, `dynamics`, `field`, and `emission` modules remain private implementation details.

`VisionRecipe` is `Clone + Copy + Debug + PartialEq + Eq` in the archived source.

Its raw parameters are `pub(super)` so tests and math modules within vision can inspect and modify copies.

External crate consumers cannot assign arbitrary recipe fields directly.

The public constructor is `VisionRecipe::fixed_v1()`.

Public getters include `geometry()` and `climb_steps()`.

The current CLI therefore cannot switch to arbitrary diagnostic recipes or the shifted 255-tick variant through its existing public flags.

If a diagnostic API is needed later, expose a narrow validated constructor or named profile rather than making all fields public by default.

### 7.2 Error contract

`VisionError::InvalidGeometry` — radius/height invalid or non-expanding frustum geometry.

`VisionError::InvalidVelocity` — zero velocity or equal free-orbit magnitudes.

`VisionError::ZeroClimbSteps` — N=0.

`VisionError::ClockOverflow` — checked absolute clock/index product cannot fit.

`VisionError::Finished` — stepping or querying beyond a terminal rim miss.

A valid recipe can still have no reachable simultaneous alignment.

A valid recipe can still have an off-axis upper landing.

Those outcomes are intentionally not rejected at recipe construction.

There is a defensive `ZeroClimbSteps` mapping if the sampler returns None at a landing; that reason is imprecise but unreachable under validated current invariants.

No need to change it during M5 unless a real error-handling flaw is demonstrated.

### 7.3 Machine API

```rust
VisionMachine::new(recipe: VisionRecipe, seed: u32) -> Result<VisionMachine, VisionError>
VisionMachine::recipe(&self) -> VisionRecipe
VisionMachine::seed(&self) -> u32
VisionMachine::emissions(&self) -> u64
VisionMachine::snapshot(&self) -> TickRecord
VisionMachine::step(&mut self) -> Result<TickRecord, VisionError>
```

The core state is constant-size.

There is no trajectory buffer.

`TickRecord` contains:

- `tick: u64` — absolute tick.
- `cycle: u64` — one-based current cycle.
- `stage: Stage` — `Free` or `Climb`.
- `a: Turn32` — observable local A phase.
- `c: Turn32` — observable local C phase.
- `climb_step: Option<u32>` — None during free orbit, Some(j) during climb.
- `total_climb_steps: u32` — recipe N.
- `event: MotionEvent` — exact observed event.

`MotionEvent` variants: `Initial`, `Advance`, `Transfer { incoming_a, incoming_c }`, `Emit { pair }`, `RimMiss`.

`pair()` returns Some only for an emission.

`is_terminal()` returns true only for RimMiss.

An emission finishes a successful cycle but does not terminate the machine.

### 7.4 CLI contract

Binary name: `vision`.

Package: `k8dnz-cli`.

| Flag | Default | Meaning |
|---|---|---|
| `--pairs` | 1 | Positive decimal requested emission count (u64) |
| `--seed` | 0 | Unsigned decimal seed (u32) |
| `--max-ticks` | 65536 | Positive decimal absolute invocation budget (u64) |
| `--trace` | false | Write every observed tick record to stderr |
| `--raw` | false | Write exactly six bytes per pair to stdout |
| `--help` | — | Clap usage |

The current CLI does not expose direct indexing, inverse queries, period reports or arbitrary recipe parameters.

The library contains those capabilities; a future small diagnostic CLI can expose them deliberately.

The existing simulator should remain an independent sequential reference.

Default human-readable stdout:

```text
pair=1 tick=256 a=00A0FF c=FF5F00
```

Default stderr summary:

```text
model=fixed-v1 seed=0 ticks=256 transfers=1 emissions=1 status=complete
```

Trace record fields in stable order:

```text
tick=0 cycle=1 stage=free a_raw=2147483648 c_raw=0 climb_step=- total_climb_steps=128 event=initial
tick=128 cycle=1 stage=climb a_raw=2147483648 c_raw=0 climb_step=0 total_climb_steps=128 event=transfer incoming_a_raw=0 incoming_c_raw=2147483648
tick=256 cycle=1 stage=climb a_raw=0 c_raw=2147483648 climb_step=128 total_climb_steps=128 event=emit a=00A0FF c=FF5F00
tick=257 cycle=2 stage=free a_raw=2231369728 c_raw=4177526784 climb_step=- total_climb_steps=128 event=advance
```

For one pair, trace contains 257 tick records plus summary.

For 16 reference pairs, trace contains 4,097 tick records plus summary.

Output includes no extra reset record.

Exit codes:

| Code | Meaning |
|---:|---|
| 0 | Requested count completed, or help |
| 1 | I/O or internal failure |
| 2 | Argument or validation error |
| 3 | Budget exhausted |
| 4 | Terminal upper-rim miss |

A budget ending on the actual emission tick succeeds.

A budget ending one tick before emission returns code 3.

A failed multi-pair run may preserve earlier complete pairs.

An I/O failure may leave incomplete bytes.

Never accept a nonzero-exit file as a complete stream.

The rim-miss status exists in the CLI but is not reachable through its exposed fixed recipe; core tests cover the underlying condition.

The simulator propagates write and flush errors.

No trace or diagnostics should be included in a raw stdout file.

Cargo compiler warnings are printed to stderr; using the built binary avoids repeated build warning noise.

---

## 8. M1 — Exact simultaneous alignment

### 8.1 Problem statement

Given initial phases a0 and c0, positive stored magnitudes v_a and v_c, and Q=2^32, find every positive integer free-orbit tick t satisfying both inward contacts.

The individual equations are:

```text
v_a*t ≡ -a0       (mod Q)
v_c*t ≡ c0 - H    (mod Q)
```

Do not confuse phase equality with contact.

Do not introduce an alignment window in the solver; the active model uses epsilon zero.

A generic solver should also handle zero or equal velocities mathematically, even though a valid physical recipe rejects them.

The goal is to avoid iterating up to Q ticks.

### 8.2 Reduced congruence

For one equation `v*t = d (mod Q)`:

- When v=0 and d=0, every integer tick works: residue 0, period 1.
- When v=0 and d!=0, no tick works.
- Otherwise compute `g=2^trailing_zeros(v)`.
- This is exactly gcd(v,Q) because Q is a power of two.
- If d is not divisible by g, the individual contact is unreachable.
- Otherwise reduce to `v'=v/g`, `d'=d/g`, `p=Q/g`.
- v' is odd and invertible modulo p.
- Solve `t ≡ d' * inverse(v') (mod p)`.

All periods are positive powers of two.

The maximum p is Q, which requires a u64 representation.

### 8.3 Modular inverse implementation

The Rust helper `inverse_odd(odd: u32) -> u32` computes the inverse modulo 2^32.

Start with x=1, a valid inverse modulo two.

Repeat `x = x*(2-odd*x)` using explicit u32 wrapping arithmetic five times.

Each iteration doubles the number of correct low bits.

Five iterations produce 32 correct bits.

The inverse modulo Q also supplies the inverse modulo any smaller power of two.

The product with reduced distance is wrapping u32 multiplication.

The reduced residue is masked with `period-1` in u64 arithmetic.

Do not use normal overflowing multiplication in debug mode.

### 8.4 Combine both equations

Let the reduced equations have residues r_a, r_c and periods p_a, p_c.

Let large be the equation with larger period and small the other.

The smaller period divides the larger one.

Compatibility requires:

```text
large.residue & (small.period - 1) == small.residue
```

If compatibility fails, return None.

If compatibility holds, the larger congruence is the complete solution.

The joint free-orbit recurrence period is `max(p_a,p_c)`.

The first strictly positive solution is the joint residue, unless it is zero.

When residue is zero, the first positive solution is the period itself.

This convention matches the move-before-contact machine.

### 8.5 API and semantics

Location: `vision/math/alignment.rs`.

```rust
pub struct Alignment {
    pub first_tick: u64,
    pub period: u64,
}

pub fn solve_alignment(
    a0: Turn32,
    c0: Turn32,
    v_a: Turn32,
    v_c: Turn32,
) -> Option<Alignment>;

pub fn alignment_for_recipe(
    recipe: VisionRecipe,
) -> Result<Option<Alignment>, VisionError>;
```

The signatures above are interface summaries, not paste-ready Rust definitions.

`Alignment` derives Clone, Copy, Debug, PartialEq, Eq.

`solve_alignment` accepts mathematical inputs without recipe validation.

`alignment_for_recipe` validates the recipe first and then calls the general solver.

The period is recurrence of uninterrupted free orbit, not successful reset-cycle duration.

Once transfer occurs the free-orbit recurrence no longer describes actual subsequent states.

A valid recipe can yield `Ok(None)`.

### 8.6 M1 reference and boundary cases

| Case | First positive tick | Period |
|---|---:|---:|
| fixed-v1 | 128 | 256 |
| Both starts advanced one tick | 127 | 256 |
| Only A advanced | None | — |
| Initial A=0, C=H, v_a=1, v_c=3 | Q | Q |
| a0=v_a=0xffffffff, v_c=0x80000001, c0=H-v_c | Q-1 | Q |
| Both stationary at contacts | 1 | 1 |
| Stationary A not at contact | None | — |

The near-maximum case is solved with bounded arithmetic, not by stepping billions of ticks.

No runtime speedup factor has been measured.

The two inverses together require at most ten refinement iterations, independent of the first contact tick.

### 8.7 Verification

Nine new tests passed.

All 65,536 combinations of phases and speeds on a 16-position grid matched exhaustive modular equations.

The grid includes stationary and equal-speed cases for mathematical completeness.

The physical recipe subset contains 10,752 configurations: 16 initial A positions, 16 initial C positions, velocities 1..7, unequal magnitudes.

That subset gave 624 hits and 10,128 misses.

The same results were obtained from the actual reference state machine.

An independently implemented extended Euclidean calculation was also compared with the small-grid enumeration.

The hit fraction of the subset is approximately 5.80%; it is not the probability of alignment over arbitrary continuous or 32-bit parameter distributions.

M1 introduced no additional dependencies and changed no base motion source beyond the math module declaration.

---

## 9. M2 — Closed-form trajectory and direct emission

### 9.1 Successful cycle law

Let F be `alignment.first_tick`.

Let N be the recipe climb length.

The first arrival at the upper rim is `F+N` if lower contact is reachable.

Let `L=(H + N*v_l) mod Q` be A's landing phase.

The upper gate succeeds iff L is zero or H.

Equivalently, `N*v_l ≡ 0 (mod H)`.

Define T as `F+N` only for a valid landing.

The reset policy repeats the same successful motion each cycle.

The n-th successful emission occurs at absolute tick `n*T` with n starting at 1.

Absolute time continues across cycle boundaries.

The color is sampled at this absolute time.

Geometry, phase and event positions can be computed without any earlier state.

### 9.2 Record indexing

Tick zero is a special case: cycle=1, local_tick=0.

For positive ticks in a successful cycle:

```text
cycle = floor((tick-1)/T) + 1
local_tick = ((tick-1) mod T) + 1
```

Using tick-1 ensures that tick=T is the terminal record of cycle 1, not the beginning of cycle 2.

For a non-emitting recipe use cycle 1 and local_tick=tick.

If lower contact is impossible, there is no rim end tick; free orbit continues indefinitely up to clock limits.

If contact succeeds but landing fails, the terminal tick is F+N.

A request beyond that tick returns Finished.

At the terminal tick return RimMiss itself, not an error.

### 9.3 Direct state calculation

When there is no contact or local_tick<F:

```text
A = a0 + v_a*local_tick (mod Q)
C = c0 - v_c*local_tick (mod Q)
stage = Free
climb_step = None
```

Use the low 32 bits of local_tick deliberately, because multiplication is modulo Q.

The event at absolute tick zero is Initial; otherwise Advance.

When local_tick>=F:

```text
j = local_tick-F
A = H + v_l*j (mod Q)
C = A + H (mod Q)
stage = Climb
climb_step = Some(j)
```

At j=0 emit a Transfer record with incoming phases zero and H.

For 0<j<N use Advance.

At j=N, if landing succeeds, call the existing sample_pair with the current absolute tick and seed.

At j=N, if landing fails, use RimMiss.

There is no separate mathematical color implementation in ClosedForm.

For valid state requests j fits u32 because the known climb length bounds it.

### 9.4 Public API

Location: `vision/math/closed_form.rs`.

`ClosedForm` derives Clone, Copy, Debug.

Private fields: recipe, seed, alignment: Option<Alignment>, landing_phase: Turn32.

```text
ClosedForm::new(recipe, seed) -> Result<Self, VisionError>
ClosedForm::alignment(&self) -> Option<Alignment>
ClosedForm::first_rim_tick(&self) -> Option<u64>
ClosedForm::landing_is_valid(&self) -> bool
ClosedForm::cycle_ticks(&self) -> Option<u64>
ClosedForm::record_at(&self, tick: u64) -> Result<TickRecord, VisionError>
ClosedForm::emission_at(&self, index: NonZeroU64) -> Result<Option<TickRecord>, VisionError>
```

`landing_is_valid` checks the hypothetical computed orientation even if lower contact is unreachable; do not interpret true as proof the machine can emit.

`cycle_ticks` requires both reachable contact and valid landing.

`first_rim_tick` includes unsuccessful arrival.

`emission_at` returns None for a non-emitting recipe.

It uses checked multiplication of T and the nonzero index.

It returns ClockOverflow for a successful recipe when the requested emission is beyond the u64 domain.

No production loop is required for record_at or emission_at.

The existing sequential simulator remains unchanged.

### 9.5 Large-index verified vectors

| Scenario | Index | Tick | A | C |
|---|---:|---:|---|---|
| Reference first | 1 | 256 | 00A0FF | FF5F00 |
| Shifted first | 1 | 255 | 00A2FF | FF5D00 |
| Billionth reference | 1000000000 | 256000000000 | 80FF00 | 7F00FF |
| Long-orbit recipe first | 1 | 4294967423 | 00FF6D | FF0092 |
| Last reference emission fitting u64 clock | 72057594037927935 | 18446744073709551360 | FF0060 | 00FF9F |

At the maximum u64 tick, the reference model is on the following cycle at j=127 and event Advance.

The next full reference emission would overflow the clock and is rejected.

The long-orbit recipe uses a contact at Q-1 plus 128 climb steps.

The first reference alignment at Q-1 is computed directly by M1.

### 9.6 Verification

Ten new tests passed in the M2 run.

Five seeds and seventeen reference cycles were compared: 21,760 advancing records, plus initial records.

The generalized test compares 21,504 recipes across 40 requested ticks, stopping if the reference machine terminates.

It uses the 10,752 physical free-orbit grid configurations with two climb settings each.

The compatible climb has N=4 and v_l=2^29.

The incompatible climb has N=4 and v_l=1.

Some recipes never contact in either climb setting; do not call all compatible-climb recipes successful emissions.

The tests cover impossible alignment, exact and swapped landing, rim miss, reset, large indices, invalid recipes and overflow.

M2 removes the need for sequential stepping to query one indexed event.

Producing all output records still requires work proportional to the number of records requested.

The term constant time is with respect to elapsed ticks for fixed-width arithmetic, not a claim of constant hardware latency or a measured runtime.

---

## 10. M3 — Periodicity, symmetry and resonance

### 10.1 Sampled hue period

At a successful landing with fixed seed s and landing phase L, the n-th raw hue is:

```text
h_n = (L + Q/4 + s + n*5*T*(Q/4096)) mod Q
```

The expression for implementation should reduce time modulo 4096 or use safe wrapping arithmetic; do not multiply an arbitrary u64 by Q without checking width.

Define `D = (5*(T mod 4096) mod 4096)*(Q/4096)` as the raw per-emission hue step.

The temporal field is periodic modulo 4096 ticks.

Since 5 and 4096 are coprime, the hue period is:

```text
P = 4096 / gcd(4096,T)
```

Because the modulus is a power of two:

```text
P = 4096 >> min(trailing_zeros(T),12)
```

T is strictly positive for successful cycles.

P belongs to {1,2,4,8,16,32,64,128,256,512,1024,2048,4096}.

### 10.2 Reference reports

| Measure | Original | Shifted |
|---|---:|---:|
| T | 256 | 255 |
| P (hue period) | 16 | 4096 |
| Minimal RGB sequence period | 16 | 4096 |
| T*P (motion/field recurrence ticks) | 4096 | 1044480 |
| Distinct ordered pairs | 16 | 1530 |
| Repeated samples | 0 | 2566 |
| Alphabet coverage | 1.04575% | 100% |
| Half-period swaps | true | true |

The coverage factor is 1530/16 = 95.625.

The hue period factor is 4096/16 = 256.

Do not confuse the two factors.

The 255-tick profile is constructed by advancing both free starts by one step.

It has identical geometry, climb velocity, climb duration and final orientation to fixed-v1.

### 10.3 Complete period table

| T examples | P | Distinct pairs | Multiplicity histogram |
|---|---:|---:|---|
| 4096,8192 | 1 | 1 | {1:1} |
| 2048 | 2 | 2 | {1:2} |
| 1024 | 4 | 4 | {1:4} |
| 512 | 8 | 8 | {1:8} |
| 256 | 16 | 16 | {1:16} |
| 128 | 32 | 32 | {1:32} |
| 64 | 64 | 64 | {1:64} |
| 32 | 128 | 128 | {1:128} |
| 16 | 256 | 256 | {1:256} |
| 8 | 512 | 512 | {1:512} |
| 4,4100 | 1024 | 1024 | {1:1024} |
| 2,258,4098 | 2048 | 1530 | {1:1012,2:518} |
| 255,257,4097 | 4096 | 1530 | {2:494,3:1036} |

The general table expresses the mathematical field relationship; recipe_for_duration in tests creates validated compatible cycles for all periods.

Not every arbitrary T is necessarily reachable under the original fixed velocities and starts.

The current public CLI exposes only the original reference recipe.

### 10.4 Exact alphabet coverage and collisions

The top field partitions Q raw hue values into 1530 contiguous quantization cells.

The sampled hue lattice has P equally spaced points.

Thus distinct pair count is `min(P,1530)` under this field.

At P=4096:

- 494 colors occur twice.
- 1,036 colors occur three times.
- Every pair in the canonical alphabet occurs.
- 494*2+1036*3=4096.
- 4096-1530=2566 repeated samples beyond the first occurrence per rank.

At P=2048:

- 1012 colors occur once.
- 518 colors occur twice.
- 1012+518*2=2048.

A collision at two positions is not a shorter sequence period.

The smallest complete RGB period must divide the full hue period.

The implementation tests successive halving of the sequence period.

M3 verifies the expected minimal RGB period for each tested recipe/seed combination.

A useful deduction: for P>1, half-period swapping produces a different ordered pair because complement channels cannot all equal their own complements at brightness 255.

Thus the half-period is not a valid RGB period; since all candidate periods divide P and are powers of two, the minimal ordered RGB period equals P for the current field.

Do not automatically apply this proof to a future field.

### 10.5 Symmetries and equivalences

Adding half a turn to seed reverses the A/C ordered pair.

Changing valid upper landing orientation reverses it as well.

For P>1, advancing the emission index by P/2 reverses the pair.

For P=1, no half-period index operation is defined.

The current report represents that case as None.

Adding an integer multiple of 4096 to T preserves the complete indexed color sequence when seed and landing orientation match.

The specific verified example is T=255 versus T=4351, compared for all 4096 emissions with seed 42.

Motion schedules and absolute arrival times remain distinct.

For indexed colors only, the effective phase offset is seed+landing_phase modulo Q (plus the fixed height shift).

A seed shifted by H and a landing phase reversed by H can cancel.

These equivalences are useful when avoiding redundant future parameter searches.

### 10.6 Period API

Location: `vision/math/period.rs`.

```rust
pub const FIELD_PERIOD_TICKS: u64 = 4096;

pub struct PeriodReport {
    pub cycle_ticks: u64,
    pub hue_period: u64,
    pub rgb_period: u64,
    pub recurrence_ticks: u64,
    pub distinct_pairs: usize,
    pub repeated_samples: usize,
    pub multiplicity_histogram: BTreeMap<usize, usize>,
    pub half_period_swaps: Option<bool>,
}
```

`sampled_hue_period(cycle_ticks: NonZeroU64) -> u64` computes P directly.

`analyze_period(model: &ClosedForm) -> Result<Option<PeriodReport>, VisionError>` returns None for non-emitting recipes.

It checks `T*P` for overflow.

It uses at most 4096 direct emission queries and a bounded temporary Vec and BTreeMap.

Histogram keys are occurrence multiplicities, not pair ranks.

The report's recurrence_ticks refers to the complete sampled hue period (and motion cycle recurrence), not a general arbitrary state recurrence at tick zero with record metadata.

The absolute tick and cycle counters do not reset.

The module duplicates the existing field period constant by design to avoid modifying verified field source; future field revisions must keep those constants and formulas synchronized or introduce a shared versioned contract.

### 10.7 Verification

Nine M3 tests passed.

Thirteen possible P values and five seeds were tested (65 configurations).

Seed choices: 0, 1, 42, H and u32::MAX.

The tests cover full coverage and multiplicity, longer-period repeats, collision versus repetition, timing equivalence, seed/landing symmetry, non-emitting recipes and integer boundaries.

All M3 results were reproduced in the latest M4 regression run.

---

## 11. M4 — Inverse mathematics

### 11.1 Canonical top-rim alphabet

At the upper rim brightness=255.

For hue h in [0,Q), the current field gives six sectors, each with 255 unique ramp positions.

The canonical rank is:

```text
K = 1530
rank(h) = floor(K*h/Q)
```

A valid rank is an integer in [0,1530).

Sector = rank/255, using floor integer division.

Up = rank mod 255.

Down = 255-up.

Generate A via the six-sector formula at brightness 255.

Generate C by channel-wise complement.

Every valid rank yields one distinct ordered pair.

Every valid upper-rim pair maps to one rank.

A pair with complementary RGB values is not necessarily valid: for example gray triples with complementary channels lie off the six-sector hue perimeter.

The inverse function must verify the complete six bytes, not merely the first color or a complement sum.

### 11.2 Pair rank API

Location: `vision/math/inverse.rs`.

```text
UPPER_PAIR_ALPHABET: u16 = 1530
pair_for_rank(rank: u16) -> Option<[u8;6]>
rank_for_pair(pair: [u8;6]) -> Option<u16>
```

pair_for_rank rejects rank>=1530.

rank_for_pair tests up candidates for sectors 0 through 5:

```text
[g, 255-r, b, 255-g, r, 255-b]
```

It skips candidate up=255, which belongs to the adjacent sector's canonical boundary.

It regenerates the corresponding complete pair and checks equality.

Return None for invalid pairs.

This algorithm is bounded by six candidates and does not require a stored dictionary.

### 11.3 Hue bounds

For rank k, exact raw hue interval is half-open:

```text
lo = ceil(k*Q/K)
hi = ceil((k+1)*Q/K)
[lo,hi)
```

Use u64 for lo and hi because the final hi equals Q.

The length is either 2,807,168 or 2,807,169 raw seed/hue values.

The intervals partition [0,Q) without gaps or overlaps.

The helper uses bounded ceiling division `(n+d-1)/d`.

Its current products fit u64 with a wide margin.

Do not reuse that helper for arbitrary unbounded inputs without checking overflow.

Boundary tests compare both ends of each interval against the existing field sampler and confirm adjacent outside values differ.

The boundary test intentionally wraps Q and the value before zero into u32 hue.

### 11.4 Inverse emission indices

Given recipe, seed and target bytes, build ClosedForm and validate the recipe.

If no cycle can emit, return Ok(None).

If target bytes are invalid, return a report with an empty indices vector.

For an emitting model, let T=cycle_ticks and P=sampled_hue_period(T).

Let `base=(L+Q/4+seed) mod Q`, where L is first A landing phase.

Let `step=(T mod 4096)*5*(Q/4096) mod Q`.

The n-th hue is `(base+step*n) mod Q`.

The sampled hues lie on a lattice with spacing `g=Q/P`.

Their common residue modulo g is `base mod g`.

Given target interval [lo,hi), the first possible lattice point is:

```text
h = lo + ((base mod g + g - lo mod g) mod g)
```

Advance h by g while h<hi.

For each such h, solve `step*n ≡ h-base (mod Q)`.

Reuse M1's generic solve_alignment with synthetic second dot stationary at H.

Set the synthetic initial A phase to `(base-h) mod Q`.

Set synthetic v_a=step, v_c=0, c0=H.

M1 returns the first strictly positive matching index in [1,P].

The case of zero step (P=1) is correctly supported by the stationary branch.

Sort the resulting indices ascending.

No full period scan is needed.

Because P<=4096 and the hue interval length is less than three minimum lattice spacings, each target yields at most three candidates per period.

For further matches add integer multiples of P to the one-based index, subject to the clock limit.

Do not confuse an index recurrence with an absolute tick recurrence.

### 11.5 Inverse emission API and example

```rust
pub struct EmissionMatches {
    pub cycle_ticks: u64,
    pub period: u64,
    pub indices: Vec<u64>,
}
```

`inverse_emissions(recipe: VisionRecipe, seed: u32, target: [u8;6]) -> Result<Option<EmissionMatches>, VisionError>`.

None denotes a non-emitting valid recipe.

Some with empty indices denotes an unreachable target in that recipe/seed alphabet (including invalid pair bytes).

Invalid recipe returns Err(VisionError).

Verified target `00A0FF FF5F00` has rank 860.

For fixed-v1 with seed zero, the matches are [1] in period 16.

For shifted 255-tick with seed zero, the matches are [1331,2253,3840] in period 4096.

| Index | Absolute tick |
|---:|---:|
| 1331 | 339405 |
| 2253 | 574515 |
| 3840 | 979200 |

Adding 4096 to any of these indices reproduces the same pair for the shifted recipe.

At future indices, check clock multiplication before using emission_at.

### 11.6 Inverse seed intervals

For a fixed successful recipe and one-based emission index n, construct a zero-seed model.

Let `base=(L+Q/4+time_shift(n*T)) mod Q`.

The seed must satisfy `(base+seed) mod Q ∈ [lo,hi)`.

The entire set is represented by one modular interval:

```text
start = (lo-base) mod Q
len = hi-lo
```

`SeedInterval` has public `start: u32` and `len: u32`.

It derives Clone, Copy, Debug, PartialEq, Eq.

`contains(seed)` uses `seed.wrapping_sub(start) < len` (the comparison is strict).

It contains exactly len consecutive raw seeds modulo Q.

It may wrap across zero.

The returned interval is exact for one requested pair at one specified emission, not an equivalence claim over all emissions.

`seed_interval(recipe: VisionRecipe, index: NonZeroU64, target: [u8;6]) -> Result<Option<SeedInterval>, VisionError>`.

None means no successful cycle or invalid target bytes.

Clock overflow is checked by the direct emission query.

The current implementation queries the record before validating target rank; do not assume an invalid target suppresses a clock error.

### 11.7 Verified wrapping example

Target `00A0FF FF5F00` at index 1 in fixed-v1:

```text
rank = 860
lo = 2414164624
hi = 2416971793
base = 2415919104
start = 4293212816
len = 2807169
```

The interval includes seeds 4,293,212,816 through 4,294,967,295 inclusive.

It also includes seeds zero through 1,052,688 inclusive.

It includes both zero and u32::MAX.

It excludes H.

The total is exactly 2,807,169 raw seeds.

Do not store each seed individually.

Do not treat the interval size as extra freely usable information about the pair.

Those seeds are indistinguishable for that one constrained observation.

### 11.8 Inverse verification and scope

Nine new tests passed in 0.60 seconds (debug test execution, not a production benchmark).

The full vision unit suite passed in 0.81 seconds.

All 1530 ranks and their boundaries were checked.

All 13 periods, 5 selected seeds, 2 landing orientations and 1530 targets were compared against a forward enumeration.

That is `13*5*2*1530 = 198900` inverse queries.

The expected total matched indices is `10*(1+2+...+4096 over powers of two) = 81910`.

The results matched exactly, including the order and multiplicity of indices.

Seed boundary tests cover 2 recipes, 2 emission indices (1 and one billion), 1530 ranks = 6120 intervals.

For each interval both included endpoints and the two immediate excluded neighboring seeds are checked using ClosedForm.

The interval lengths sum to Q for every recipe/index grouping.

Clock boundaries and non-emitting recipes were verified.

The new solver is specialized to the current field and assumes its exact sector quantization.

It does not invert arbitrary new wave formulas.

It does not solve a desired sequence with a single shared seed yet.

It does not implement a general reversible file codec.

---

## 12. How to run the project

### 12.1 Check the current local setup

The next session should first verify the actual files and toolchain, without Git.

```bash
cd /Users/mymac/Desktop/K8DNZ
pwd
rustc --version
cargo --version
find crates/k8dnz-core/src/vision -type f | sort
ls -l crates/k8dnz-cli/src/bin/vision.rs crates/k8dnz-cli/tests/vision_cli.rs
cat crates/k8dnz-core/src/vision/mod.rs
cat crates/k8dnz-core/src/vision/math/mod.rs
```

If the local path changes, adapt it rather than creating a new project.

If an expected file is missing, diagnose before overwriting it.

Do not run the historical patch1 installer because it requires the now-deferred Git branch setup.

### 12.2 Format only new or changed files

```bash
rustfmt --edition 2021 crates/k8dnz-core/src/vision/math/mod.rs
```

Rustfmt will follow module children.

Avoid broad formatting of legacy code unless specifically authorized.

Before M5, no change should be required to base geometry, dynamics, emission or field.

### 12.3 Targeted mathematical tests

```bash
cargo test -p k8dnz-core --lib vision::math::alignment -- --nocapture
cargo test -p k8dnz-core --lib vision::math::closed_form -- --nocapture
cargo test -p k8dnz-core --lib vision::math::period -- --nocapture
cargo test -p k8dnz-core --lib vision::math::inverse -- --nocapture
```

Expected pre-M5 isolated counts: 9, 10, 9, 9.

The combined mathematics count is 37.

### 12.4 Full targeted regression baseline

```bash
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --lib vision -- --nocapture
cargo test -p k8dnz-core --test vision_cycle
cargo test -p k8dnz-cli --bin vision
cargo test -p k8dnz-cli --test vision_cli
cargo test -p k8dnz-core --test cadence_ticks_stable --test golden_stream
```

Pre-M5 expectations: 56+8+2+9+3=78 passes.

The vision lib filter leaves one non-vision unit test filtered out in the latest log.

If M5 adds m new vision unit tests, the expected targeted count becomes 78+m, assuming no intentional removal or additions elsewhere.

Do not count isolated test reruns as new unique tests.

### 12.5 Workspace verification

```bash
unset UPDATE_GOLDENS
cargo test --workspace
```

This was last observed passing after Patch 3.

Run again before claiming a fresh complete workspace status.

The earlier total was 276 successful test executions across many targets.

The latest M4 log does not contain a complete workspace run.

Do not assert a new total until the actual output is available.

### 12.6 Simulator usage

Generate one human-readable pair:

```bash
cargo run -q -p k8dnz-cli --bin vision
```

Generate a reference period:

```bash
cargo run -q -p k8dnz-cli --bin vision -- --pairs 16 --seed 0
```

Swap both emitted colors through seed offset H:

```bash
cargo run -q -p k8dnz-cli --bin vision -- --pairs 1 --seed 2147483648
```

Generate one trace to a separate file:

```bash
cargo build -p k8dnz-cli --bin vision
./target/debug/vision --pairs 1 --trace > pairs.txt 2> trace.txt
wc -l pairs.txt trace.txt
head -n 3 trace.txt
tail -n 3 trace.txt
```

Expected one human-readable pair, 257 tick records and one summary line in trace.txt.

If CARGO_TARGET_DIR overrides target, use the actual binary location.

The original CLI max tick budget allows at most 256 complete reference emissions by default.

For 1,000 reference pairs request at least 256,000 ticks:

```bash
cargo run -q -p k8dnz-cli --bin vision -- --pairs 1000 --max-ticks 256000 --raw > pairs1000.bin
wc -c pairs1000.bin
```

Expected 6000 bytes if command exits zero.

This is generation of a structured repeated sequence, not compression.

### 12.7 Reference stream check

```bash
cargo run -q -p k8dnz-cli --bin vision -- --pairs 16 --seed 0 --raw > pairs.bin
wc -c pairs.bin
shasum -a 256 pairs.bin
hexdump -C pairs.bin
```

Expected exactly 96 bytes and the checksum given in Section 6.

Raw output must not contain text trace or summary.

The command's stderr may contain preexisting compiler warnings.

Check exit status promptly after generation if using interactive shell.

### 12.8 Clean-directory executable proof

This reproduces the earlier Patch 3 check. It assumes a native build and standard Cargo target paths. It writes a temporary proof directory, leaves it available for inspection and does not edit project source.

```bash
bash <<'BASH'
set -euo pipefail
cd /Users/mymac/Desktop/K8DNZ
target_dir="${CARGO_TARGET_DIR:-$PWD/target}"
case "$target_dir" in
  /*) ;;
  *) target_dir="$PWD/$target_dir" ;;
esac
cargo build -p k8dnz-cli --bin vision --target-dir "$target_dir"
cargo build --release -p k8dnz-cli --bin vision --target-dir "$target_dir"
proof_dir=$(mktemp -d)
mkdir "$proof_dir/dbg" "$proof_dir/opt"
cp "$target_dir/debug/vision" "$proof_dir/dbg/"
cp "$target_dir/release/vision" "$proof_dir/opt/"
cd "$proof_dir"
(cd dbg && ./vision --pairs 16 --seed 0 --raw) > a.bin
(cd opt && ./vision --pairs 16 --seed 0 --raw --trace) > b.bin 2> trace.txt
cmp a.bin b.bin
test "$(wc -c < a.bin)" -eq 96
expected=e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
actual=$(shasum -a 256 a.bin | cut -d ' ' -f 1)
test "$actual" = "$expected"
code=0
(cd opt && ./vision --pairs 1 --max-ticks 255 --raw) > short.bin || code=$?
test "$code" -eq 3
test ! -s short.bin
(cd opt && ./vision --pairs 1 --max-ticks 256 --raw) > one.bin
test "$(wc -c < one.bin)" -eq 6
cmp one.bin <(head -c 6 a.bin)
printf '\nVISION V1 VERIFICATION PASSED\n'
printf 'Debug/release equality: PASS\n'
printf 'Trace independence: PASS\n'
printf 'Clean-directory execution: PASS\n'
printf 'Binary size: 96 bytes\n'
printf 'SHA-256: %s\n' "$actual"
printf 'Short budget rejection: PASS\n'
printf 'Exact budget acceptance: PASS\n'
printf 'Proof directory: %s\n' "$proof_dir"
BASH
```

The earlier equivalent script passed.

The current handoff adds relative target directory normalization as a robustness improvement; the revised script has not been executed on the user's Mac.

Do not claim it verifies later mathematical modules' release-mode behavior by itself: the CLI remains sequential.

### 12.9 Check source size

```bash
wc -l crates/k8dnz-core/src/vision/*.rs
wc -l crates/k8dnz-core/src/vision/math/*.rs
wc -l crates/k8dnz-core/tests/vision_cycle.rs
wc -l crates/k8dnz-cli/src/bin/vision.rs crates/k8dnz-cli/tests/vision_cli.rs
```

The earlier 1,794 total Rust lines were measured at Patch 3 and include tests and comments.

Do not use that number as the current M4 code size.

The current math module line counts are not available in the latest log.

A current source bundle and line-count report will improve the next handoff.

---

## 13. Verification chronology and evidence ledger

### 13.1 Patch-by-patch status

| Patch | Main accomplishment | Targeted count at completion |
|---|---|---:|
| 0 | Preserve legacy and establish selected regressions | Baseline |
| 1 | Deterministic motion and exact geometry | Motion subset |
| 2 | Field, ordered pairs and reset | 30 |
| 3 | Standalone simulator and independent binary proof | 41 |
| 4 | Dedicated renderer | Deferred |
| M1 | Modular lower-contact solver | 50 |
| M2 | Closed-form trajectories and indexed pairs | 60 |
| M3 | Recurrence and collision analysis | 69 |
| M4 | Inverse emission and seed solving | 78 |
| M5 | Joint sequence capacity | Not implemented |
| M6 | Benchmarks and independent final verification | Not implemented |

### 13.2 Targeted suite composition at M4

| Group | Tests |
|---|---:|
| Dynamics | 9 |
| Field | 7 |
| Emission | 3 |
| M1 alignment | 9 |
| M2 closed form | 10 |
| M3 period | 9 |
| M4 inverse | 9 |
| Vision integration | 8 |
| CLI unit | 2 |
| CLI integration | 9 |
| Legacy stable tick | 1 |
| Legacy golden streams | 2 |
| Total | 78 |

The original vision unit count is 19.

The current mathematical unit count is 37.

The current total filtered vision unit count is 56.

### 13.3 Timings in supplied debug test logs

| Patch | New isolated tests | Isolated test execution | Combined vision unit execution |
|---|---:|---:|---:|
| M1 | 9 | 0.08s | 0.08s |
| M2 | 10 | 0.19s | 0.20s |
| M3 | 9 | 0.08s | 0.34s |
| M4 | 9 | 0.60s | 0.81s |

These timings are actual log-reported test durations, not compilation durations, controlled performance measurements or per-query latencies.

The parallel Rust test runner, system load and test mix differ between invocations.

The latest CLI integration suite took 0.63s.

The M4 isolated core compile took 5.38s in the supplied log.

The CLI package build was noisy and much longer because existing experimental targets are still built.

Do not infer algorithmic slowness from Cargo build duration.

### 13.4 Patch 3 proof

Terminal B printed all PASS markers for:

- Debug/release equality.
- Trace independence.
- Clean-directory execution.
- Binary size 96 bytes.
- Exact reference checksum.
- Short budget rejection.
- Exact budget acceptance.

It then printed source line counts:

```text
545 dynamics.rs
47 emission.rs
154 field.rs
14 mod.rs
134 recipe.rs
894 core vision files total
287 vision.rs CLI
376 vision_cycle.rs integration tests
237 vision_cli.rs integration tests
1794 combined Rust lines (calculated total)
```

The complete workspace run had 276 successful test executions, no failures, across 46 test-result summaries, including zero-test targets.

That workspace status precedes M1–M4.

### 13.5 Legacy regression expectations

`cadence_ticks_stable` verifies 993,399 ticks for 256 emissions of the older default-tuned profile.

The two `golden_stream` tests check first 32 tokens for default-tuned and baseline-shift0 profiles.

Another historical fixture test expects 16,335,504 ticks for 4,201 emissions and may depend on `text/Genesis1.txt`.

Do not confuse legacy tick counts with the 256-tick fixed-v1 cycle.

Do not regenerate golden streams in response to an unexpected regression.

Keep UPDATE_GOLDENS unset.

### 13.6 Warning triage

The latest logs report two existing core warnings:

- Unused imports `same_free`, `same_lock`, `same_quant` in `crates/k8dnz-core/src/recipe/format.rs`.
- Unused function `gen_pred_stream_with_omega` in `crates/k8dnz-core/src/lane/mod.rs`.

The CLI library generates 48 warnings in the latest log, mostly old ApexTrace and other experimental dead code or unused variables.

Additional binary warnings are visible for existing ARK and Apex targets.

None of the visible warnings identify a new vision math source file.

Leave these old warnings untouched during M5.

Do not automatically run cargo fix across the workspace.

A warning is not necessarily a failure; use the final test results and actual compiler error status.

### 13.7 What has not been verified

No fresh post-M4 full source diff.

No fresh full-workspace test after M4.

No controlled release-mode math benchmark.

No cross-architecture execution proof.

No proof of mathematical novelty relative to literature.

No general lossless compression measurement.

No test of a complete M5 joint sequence solver.

No renderer consuming actual Rust trace and sampled mesh colors.

No verification of a richer field model or acoustic coupling.

The notes are based on the archived source, supplied patch implementations and actual user terminal output, not an independent local Rust compile in this handoff environment.

---

## 14. Information theory: what the current results mean

### 14.1 Distinguish representation from information

A raw pair occupies 48 bits.

The current field has exactly 1530 valid ordered top-rim pairs.

An independently selectable symbol from that alphabet has maximum log2(1530) ≈ 10.5793 bits of alphabet capacity.

An 11-bit fixed-width rank can store any of the 1530 valid pairs.

The unused 11-bit values 1530 through 2047 must be rejected or reserved explicitly.

Representing a raw pair as an 11-bit rank saves 37/48 ≈ 77.08% of the raw pair representation, excluding framing.

That is removal of known structural redundancy in this output format, not compression of arbitrary six-byte strings.

A 12-bit address n-1 can identify any position in a 4096-emission period.

An address per symbol costs 12 bits, not zero bits merely because the output is obtained mathematically.

A 32-bit seed per symbol costs 32 bits if transmitted directly.

A single arbitrary byte costs 8 bits.

A one-pair-per-byte scheme with a 12-bit address expands the byte payload by 50% before overhead.

A seed per byte expands it fourfold before overhead.

An 11-bit rank per input byte is also an expansion unless another encoding eliminates overhead.

These simple baselines must not be reported as compression wins.

### 14.2 Fixed recipe, seed and length

Once recipe, seed and output count are known, the entire sequence is deterministic.

It has zero additional uncertainty conditioned on those values.

A billionth emission is addressable but does not imply a billion distinct outputs.

The reference alphabet contains 16 values visited in a predetermined order.

The shifted recipe visits 1530 distinct pairs in a 4096-emission repeating order.

The emitted colors do not create new independent information.

Generating a large deterministic repeated stream from a small descriptor is useful procedural generation.

It is not evidence that preexisting arbitrary data can be encoded into that descriptor.

### 14.3 Capacity across a shared seed

For any fixed recipe, index schedule and output length, varying one u32 seed selects at most Q distinct sequences.

The actual number is far smaller for this quantized one-dimensional field because seed intervals overlap across observations.

Do not multiply the single-symbol alphabet cardinality by itself unless the symbols can be selected independently.

The sequence inversion problem asks whether all desired pairs can arise simultaneously at their requested indices with a shared seed.

An empty intersection is an exact negative result, not a failed search requiring more brute force.

### 14.4 Parameter equivalence and effective variables

For fixed-v1's upper-rim outputs, the geometry and climb path affect whether/when an emission is possible, but the indexed color sequence itself depends only on:

- Successful landing orientation L (zero or H).
- T modulo 4096.
- Seed s.
- The selected indices.

The top height shift is fixed Q/4.

L can be absorbed into the additive seed offset.

Thus different raw parameter sets can have identical indexed colors.

If indices are fixed and only T residue and seed vary, the loose upper bound on distinct sequences is 4096*2^32 = 2^44.

That is a bound, not an exact count; quantization and equivalences can greatly reduce it.

Motion parameters may still carry information if a future codec explicitly uses motion or timing records rather than only emitted colors.

In that case account for the complete recorded schedule and decode contract separately.

### 14.5 Why joint inversion matters

Individual inverse queries already establish reachability and calculate candidates cheaply.

The next challenge is satisfying multiple constraints without separately storing one timing address or seed for every symbol.

If a large block is exactly representable by one shared descriptor, its descriptor can be compared to the original block size.

If the block is not representable, a lossless scheme needs a fallback or residuals.

Residual and fallback cost must be counted.

No arbitrary-input guarantee follows from single-symbol reachability.

No deterministic lossless method can make every possible input shorter; the number of available shorter strings is insufficient.

A useful codec would exploit structure in particular source distributions, not evade this counting constraint.

---

## 15. M5 — Next-session implementation plan

### 15.1 Objective and non-objectives

M5 is the next patch. It is not implemented at the close of this session.

Its objective is to establish exact sequence reachability and information capacity for the existing field, without altering the mechanism.

The primary question is whether a single seed can reproduce a specified collection of desired color pairs at specified emission indices.

The secondary question is how many different ordered sequences can result as a seed varies over its entire 32-bit domain.

The third question is whether any practical data mapping can exploit those reachable sequences without hiding the cost of the parameters.

Keep all current source and tests.

Do not modify the field to make these experiments succeed.

Do not extend the geometry, tolerance, timing or reset rules silently.

Do not create a compression container yet.

Do not resume ARK/ApexTrace/timemap research.

Do not add a dependency for interval sets, number theory or entropy calculations.

Do not enumerate 4,294,967,296 seeds.

Do not treat a negative reachability result as an engineering failure.

A reliable proof that a sequence is unreachable is valuable evidence.

### 15.2 Suggested patch structure

Add one source file initially:

```text
crates/k8dnz-core/src/vision/math/capacity.rs
```

Update the existing math module to declare `mod capacity;` and re-export only the intended public interface.

Leave alignment.rs, closed_form.rs, period.rs and inverse.rs unchanged for the first implementation if feasible.

Use existing `seed_interval`, `rank_for_pair`, `pair_for_rank`, `sampled_hue_period` and `ClosedForm` rather than duplicating inverse laws.

If a common private helper must be exposed within the math module, explain the reason and keep the change limited to visibility or a shared internal function.

Do not make every helper public just to make tests easier.

Keep diagnostic recipe constructors in tests unless the user explicitly requests public diagnostic profiles.

### 15.3 Suggested sequencing within M5

M5.1: modular interval representation and exact intersection.

M5.2: joint inversion across explicitly indexed desired symbols.

M5.3: exact count of distinct fixed-recipe seed-generated sequences.

M5.4: small reversible rank/byte representation experiments.

M5.5: exact storage ledger and baseline comparison.

Each substep should be independently testable.

M5.1 and M5.2 are the immediate implementation priority.

M5.3 has a useful analytical deduction below; it should not delay correct joint inversion.

M5.4 and M5.5 can be small research helpers rather than a new CLI or persistent codec format.

If M5 becomes too large, split into small patches M5a/M5b with clear checkpoints.

### 15.4 Required semantics for shared seed constraints

Each requested observation consists of a nonzero emission index and a desired valid ordered pair.

For a recipe R, one shared seed s must make every requested observation true.

Order of constraint input should not affect the result.

Duplicate identical constraints do not change the result.

Two different valid pairs requested at the same index are inconsistent.

Two different indices congruent modulo the model's period yield identical pair outputs for any seed.

Different target pairs at those equivalent indices are inconsistent.

An invalid recipe should return a typed error, as in existing modules.

A valid but non-emitting recipe should be distinguished from an emitting recipe with no satisfying seed.

An invalid pair can be treated as unreachable or as a typed invalid-target error; choose one explicitly and document it.

Do not silently drop invalid observations.

For an emitting recipe, no requested observations should yield the complete seed domain.

An index whose absolute tick would overflow should be rejected according to M2, even if the residue modulo P could be computed.

An implementation may deliberately choose a residue-only abstract constraint API, but it must be separate from the clock-bounded indexed emission contract and documented.

For an initial joint solver, validate every requested index and pair before returning early on an empty intersection if predictable error reporting is desired.

If early return intentionally suppresses subsequent invalid constraints, document this ordering policy and test it.

### 15.5 Seed interval representation

Existing `SeedInterval { start: u32, len: u32 }` is sufficient for a single color pair.

It cannot encode the full Q-length domain because Q does not fit u32.

For intersections, prefer internal linear spans with u64 endpoints.

Proposed internal structure:

```text
LinearSeedSpan { lo: u64, hi: u64 }
```

Semantics: half-open `[lo,hi)` with `0 <= lo <= hi <= Q`.

Represent a full domain as `[0,Q)`.

Represent an empty set as zero spans.

A non-wrapping modular interval converts to one span.

A wrapping modular interval converts to two spans, sorted by lower endpoint.

For `start`, `len`:

```text
end = u64(start) + u64(len)
if end <= Q:
    [start,end)
else:
    [0,end-Q), [start,Q)
```

Avoid casting `end` back to u32 before deciding whether it wraps.

Drop empty spans.

Normalize overlapping or adjacent spans to canonical sorted disjoint spans.

Use `max(lo1,lo2)` and `min(hi1,hi2)` for pairwise intersections.

Keep a resulting span only if lo<hi.

A two-pointer sweep suffices for sorted disjoint sets.

Total seed count is sum of hi-lo in u64; never use u32 for full-domain cardinality.

The initial simple implementation may use Vec, bounded by the exact interval structure.

Avoid complicated generic interval-tree abstractions.

### 15.6 Proof of bounded geometry of seed sets

Each valid single-observation seed interval has length either 2,807,168 or 2,807,169.

That is far less than half of Q.

Fix the first constraint interval and lift it to a real line segment of length at most 2,807,169.

For another modular interval of the same maximum length, at most one translated copy can overlap the first lifted segment, because the gap between copies is nearly Q.

Thus the intersection of the first constraint with any other constraint is a single interval in the lifted coordinate system, or empty.

Intersecting all such intervals stays contiguous in that lift.

When converted back to canonical [0,Q) spans, the joint result consists of at most two linear spans, split only by the wrap boundary.

This proof is specific to the current very short equal-width hue intervals.

A generic future field could have disjoint preimage arcs and require more spans.

For the current prototype, a simple canonical vector implementation is sufficient and easy to verify.

### 15.7 Proposed public API shape (not yet implemented)

A suggested first draft, subject to live source inspection:

```text
SeedConstraint {
    index: NonZeroU64,
    pair: [u8; 6],
}

SeedSpan {
    lo: u64,
    hi: u64,
}

JointSeedReport {
    cycle_ticks: u64,
    period: u64,
    spans: Vec<SeedSpan>,
    total_seeds: u64,
}

joint_seed_intervals(recipe, constraints)
    -> Result<Option<JointSeedReport>, VisionError>
```

None can mean the valid recipe cannot emit.

Some with zero total_seeds can mean the constraints are unsatisfiable.

Some with positive count lists exact permitted seeds.

For no observations under an emitting model, return one `[0,Q)` span and total_seeds=Q.

For invalid target bytes, one possible convention is unsatisfiable to stay consistent with inverse_emissions; make the decision explicit when implementing.

For the first patch, do not invent new errors unless they are needed by the interface.

Use constructors or private fields if public structs would otherwise permit inconsistent span invariants.

This is a design suggestion, not a representation already exported by the library.

### 15.8 Joint solver algorithm

1. Validate recipe with ClosedForm::new(recipe,0).
2. Determine whether a successful cycle exists.
3. Start with full-domain span `[0,Q)`.
4. For each requested observation, use the M4 seed_interval function.
5. Convert the returned modular interval into canonical linear spans.
6. Intersect with the current span set.
7. Preserve exact u64 endpoints.
8. Compute the total count.
9. Return the result with T and P.
10. For a nonempty result, a deterministic witness seed can be the lowest included raw seed.

The witness is not necessarily the best seed for future unconstrained emissions; it is simply a correct deterministic representative.

The number of constraints controls computational work.

Each per-constraint preimage is computed directly, with no seed enumeration.

The intersection itself is bounded and small.

The algorithm should return a witness only after all constraints are applied.

Witness verification should use the existing ClosedForm engine at every requested index.

Do not make the solver use the target data as a hidden input to decoding.

### 15.9 Concrete first fixtures

Fixture A: no constraints under fixed-v1.

Expected total_seeds=Q and one linear span [0,Q).

Fixture B: one reference target at index 1.

Expected canonical spans `[0,1052689)` and `[4293212816,Q)`.

Expected total=2,807,169.

Fixture C: duplicate the reference target at index 1.

Expected identical span result to Fixture B.

Fixture D: reference target at index 17 as well as index 1.

Expected identical result to Fixture B because the reference period is 16.

Fixture E: reference target at index 1 and its swapped pair at index 9.

Expected identical result to Fixture B because half-period swap holds for every seed.

Fixture F: reference target and its swapped pair both requested at index 1.

Expected no shared seed.

Fixture G: reference target at both index 1 and index 9.

Expected no shared seed because complement colors differ.

Fixture H: reference target at index 1 and a different target at index 17.

Expected no shared seed by recurrence.

Fixture I: take a fixed-v1 model with known seed 42, produce first 16 targets, then invert jointly.

Expected nonempty result containing seed 42.

Exact total is to be derived/tested, not assumed to equal one.

Fixture J: use shifted recipe and known seed H, sample nonconsecutive indices across one period and beyond.

Expected shared seed set contains H.

Fixture K: incompatible lower contact and terminal rim miss.

Expected no emitting model, not a successful empty-constraint encoding.

Fixture L: invalid recipe, invalid rank/pair and overflowing index.

Expected documented validation behavior and no panic.

### 15.10 Acceptance gate for M5a

Every previous 78 targeted tests continues to pass.

New tests exercise full domain, wrapping, empty and nonempty intersection, duplicate constraints and conflicting constraints.

New tests verify arbitrary positive indices and periodic equivalence.

New tests check each returned witness against actual forward outputs.

New tests check both endpoints of every span and immediate excluded neighbors where applicable.

At least one independent reduced-modulus or exact boundary-sweep oracle is used.

No brute force over Q seeds.

No new dependencies.

No core motion/field behavior change.

The user receives a precise explanation of which joint sequences are possible and which are impossible.

---

## 16. M5.3 — New analytical lead for exact sequence capacity

**Status:** deduction proposed while preparing this handoff; not implemented or verified in the user's Rust checkout.

This is an opportunity to reduce M5 substantially before writing a large boundary-enumeration tool.

It applies specifically to the current 1530-rank upper-rim field, the exact Q=2^32 quantization, and fixed successful recipes.

### 16.1 Definitions

Let K=1530 be the number of hue ranks.

Let Q=2^32.

Let P be the sampled hue period, a power of two at most 4096.

Let g=Q/P be the hue lattice spacing.

Let D be the raw per-emission hue increment.

Let B0=(L+Q/4) mod Q be the seed-independent offset.

For selected index n, define `offset_n=(B0+n*D) mod Q`.

Let `b_k=ceil(k*Q/K)` for k=0..K-1.

These b_k are the distinct cyclic boundaries of the rank partition.

As seed s varies, the rank at index n changes exactly at `s=(b_k-offset_n) mod Q`.

Thus the full ordered target vector is constant between the union of all translated boundaries.

The number of such cells is the number of distinct boundaries in that union, for at least one observed index.

For no observed indices, the empty sequence is one possible output regardless of seed.

### 16.2 Half-turn boundary equivalence

K is even: K=2*765.

Q is even.

For k in 0..764:

```text
b_(k+765) = b_k + H
```

This holds exactly because H is an integer and ceiling commutes with adding an integer.

Therefore shifting an index offset by H preserves the entire set of seed boundaries.

It changes the observed rank/color to its opposite, but introduces no new partition boundaries.

For P>1, the offset difference between indices separated by P/2 is H modulo Q.

For P=1 all index offsets are equal.

This is a stronger capacity consequence of the M3 half-period swap symmetry.

### 16.3 Why other sampled offsets do not share boundaries

Suppose a boundary from one index equals a boundary from another index modulo Q.

Then `b_k - b_l` must equal an integer multiple of g modulo Q.

Each b is the ceiling of an exact rational position `k*Q/K`.

The error in a difference of two such ceilings has absolute value strictly less than one raw turn unit.

Divide the exact rational difference by g: `(k-l)*P/K`.

If it is not an integer, its distance from an integer is at least 1/K.

In raw units the difference is at least g/K.

Here `g >= Q/4096 = 1,048,576`.

Therefore `g/K > 685`, far larger than the sub-unit ceiling error.

A coincident rounded boundary is impossible unless `(k-l)*P/K` is already an integer.

For P a power of two greater than one, gcd(K,P)=2.

Hence k-l must be a multiple of 765.

Within one cyclic boundary set this implies offset differences zero or H.

For P=1 all offsets are identical and only one translated set occurs.

This proof uses the current bounded period. A different field period could invalidate the gap argument.

### 16.4 Counting distinct boundary classes

For P>1, two observed indices share the same boundary set iff their difference is divisible by P/2.

This follows because D/g is odd and invertible modulo P.

For a nonempty set of selected indices S, define C as the number of distinct index residues modulo P/2.

For P=1 define C=1 for any nonempty S.

Then the union contains exactly K*C distinct cyclic boundaries.

For consecutive indices 1 through m and m>=1:

```text
if P == 1:
    B = K
else:
    B = K * min(m, P/2)
```

The formula also covers P=2, where all observed indices share the same boundaries.

For an empty index list, the reachable sequence count is 1, not zero.

### 16.5 Why distinct cells correspond to distinct output vectors

The boundary count is immediately an upper bound on the number of different ordered rank vectors.

To show equality, fix one desired vector.

Its preimage is the intersection of the individual modular seed intervals for each observation.

By the short-arc argument in Section 15.6, this preimage is either empty or one contiguous modular arc.

Within that arc every output rank is fixed.

Crossing any boundary of the union changes at least one observed rank, because the boundaries are exactly the integer starts of distinct rank cells.

Thus a nonempty preimage cannot occupy two distinct union cells separated by a boundary.

Each union cell contains at least one integer seed because distinct boundaries are integer raw coordinates.

Consequently each cell corresponds to a distinct vector.

The proposed exact sequence capacity is therefore B, not merely an upper bound, if all stated assumptions hold.

Verify this reasoning against an independent boundary sweep and Rust forward/inverse checks before making it a formal project guarantee.

### 16.6 Predicted consecutive-prefix coverage

| Prefix length m | Fixed-v1 P=16 | Shifted P=4096 | Independently selectable upper-rim sequences |
|---:|---:|---:|---:|
| 0 | 1 | 1 | 1 |
| 1 | 1530 | 1530 | 1530 |
| 2 | 3060 | 3060 | 2340900 |
| 3 | 4590 | 4590 | 3581577000 |
| 4 | 6120 | 6120 | 5479812810000 |
| 5 | 7650 | 7650 | 8384113599300000 |
| 8 | 12240 | 12240 | 1530^8 |
| 16 | 12240 | 24480 | 1530^16 |
| 128 | 12240 | 195840 | 1530^128 |
| 2048 | 12240 | 3133440 | 1530^2048 |
| 4096 | 12240 | 3133440 | 1530^4096 |

The P=16 full fixed-recipe seed family is predicted to have only 12,240 distinct complete indexed color sequences, regardless of output length after the first 8 consecutive observations.

That is approximately 13.58 bits of family-selection capacity, not 32 independently useful bits.

The P=4096 full fixed-recipe seed family is predicted to have 3,133,440 distinct complete indexed color sequences.

That is approximately 21.58 bits of family-selection capacity.

These statements concern variation over all seeds for one fixed recipe, not the number of different colors in a single fixed-seed sequence.

They are mathematical predictions requiring next-session verification.

### 16.7 Implications for research

The number of reachable two-symbol sequences is predicted to be only 3060 when two indices occupy different non-equivalent boundary classes.

The independently selectable two-symbol alphabet has 2,340,900 possibilities.

Therefore a single shared seed cannot represent arbitrary two-pair data at fixed indices, despite the enormous raw seed domain.

For the fixed recipe, observing more than P/2 distinct boundary classes cannot refine the seed partition further.

Multiple constraints can narrow an interval but do not automatically yield a uniquely determined seed.

A longer output sequence does not necessarily reveal more seed information after all boundary classes have been observed.

These are potentially negative results for a universal shared-seed codec, but useful positive results for exact capacity analysis.

Do not try to evade them by silently allowing per-symbol seeds or target-dependent index schedules without counting the additional bits.

### 16.8 Proposed verification approach

For P=1,2,4,8,16,32 and larger representative periods, independently form the translated boundary sets using exact u64 arithmetic.

For each selected index, compute `offset_n` using safe modular operations.

For each rank k, compute b_k with ceiling division.

Translate b_k by subtracting offset_n modulo Q.

Sort and deduplicate the resulting integer boundaries.

Compare distinct boundary count with the formula.

For small sets, take one witness seed at each boundary and generate the selected vector using ClosedForm.

Compare the number of unique vectors with the boundary count.

For every boundary, confirm a seed immediately before it gives a different vector.

For arbitrary selected indices, include duplicates, period repeats, half-period equivalents and shuffled order.

A full P=4096 boundary sweep has up to 3,133,440 unique boundaries; it is bounded but much heavier than a constant-time prefix count.

Do not make routine debug tests materialize millions of long vectors.

Use smaller full enumerations and larger analytical/count-only checks, with an optional release-mode stress test if needed.

For a general index list, a residue set of at most 2048 entries can compute C directly.

For consecutive prefixes, no set allocation is required; use the closed formula.

Use integer counts in core; compute log2 only in explanatory documentation or non-core diagnostics, not as part of the exact solver.

### 16.9 Candidate capacity API

Possible minimal functions:

```text
prefix_sequence_count(period: NonZeroU64, length: u64) -> Option<u64>
selected_sequence_count(period: NonZeroU64, indices: &[NonZeroU64]) -> Option<u64>
```

Validate that the period is one of the supported powers of two, not merely nonzero.

Alternatively accept a validated ClosedForm and derive P internally, avoiding arbitrary invalid periods.

Distinguish abstract periodic counts from actual clock-bounded index reachability.

Use a checked product even when present constants prove it fits.

Return 1 for an empty observation set when evaluating the abstract sequence family of a valid emitting model.

Do not return a positive count for a non-emitting model's positive-length observations.

These API names are suggestions only.

### 16.10 Parameter-space accounting beyond fixed recipes

After validating the fixed-recipe theorem, consider varying the cycle residue r=T mod 4096.

There are only 4096 possible r values for the current field.

The hue period depends on the two-adic valuation of r.

Different r with the same P can permute lattice visitation order.

They do not necessarily produce the same ordered sequence at fixed indices.

Different raw durations with equal r produce identical indexed output for identical effective seed and landing offset.

Do not count each raw duration as distinct color behavior.

Different landing orientations are equivalent to a half-turn seed shift, so varying both independently does not double the complete seed family for fixed timing.

The exact union across timing residues is a separate counting problem, potentially involving overlapping sequence families.

Start with a bound and small controlled experiments; do not claim the sum of per-residue capacities is automatically exact.

---

## 17. M5.4 — Reversible information representation experiments

### 17.1 Scope

Do not design a production file format yet.

Start with a transparent agreed mapping between ordinary byte values and canonical ranks.

Every byte b in [0,255] maps to rank b.

Every rank in [0,255] can be decoded back to the corresponding byte.

Ranks greater than 255 are invalid for this particular byte alphabet, not invalid Cadence colors.

Use the existing M4 rank functions to convert between the rank and exact six-byte pair.

This is an information representation baseline, not a compression algorithm.

### 17.2 Basic byte mapping examples

| Input byte | Decimal rank | A RGB | C RGB |
|---|---:|---|---|
| 0x00 | 0 | FF0000 | 00FFFF |
| 0x01 | 1 | FF0100 | 00FEFF |
| ASCII K | 75 | FF4B00 | 00B4FF |
| ASCII 8 | 56 | FF3800 | 00C7FF |
| ASCII D | 68 | FF4400 | 00BBFF |
| ASCII N | 78 | FF4E00 | 00B1FF |
| ASCII Z | 90 | FF5A00 | 00A5FF |
| 0xFE | 254 | FFFE00 | 0001FF |
| 0xFF | 255 | FFFF00 | 0000FF |

Note the sector change at rank 255; it is the first rank of sector 1.

The string `K8DNZ` is five bytes, not an entire codec workload.

Direct rank storage of byte-valued ranks uses 8 bits per byte if the mapping is constrained to the byte alphabet.

Storing the full RGB representation would require 48 bits per byte.

### 17.3 Fixed-recipe timing-address baseline

Under the shifted 255-tick recipe and a fixed seed, every rank is reachable in one period.

Use M4 to find each desired rank's 2 or 3 candidate emission indices.

Choose a deterministic representative, e.g. the lowest positive index.

Represent index n as address n-1 in [0,4095].

A fixed-width address uses exactly 12 bits.

Decoder uses the shared recipe and seed to calculate the indexed pair, recovers rank, and validates the byte alphabet.

This works for arbitrary individual bytes selected independently, but the addresses constitute the encoded data.

It does not preserve monotonically increasing physical time if addresses are used as independent mathematical queries; that is acceptable for a direct-access representation experiment but must be explicit.

If a future scheme insists on chronological emission indices, record gaps or absolute index values and account for them separately.

### 17.4 Candidate redundancy exploitation

The inverse solver supplies multiple matching indices for a given rank.

That gives freedom to choose a representative address according to a secondary optimization objective.

Possible future experiments: minimizing address deltas, repeated addresses, or entropy of the address sequence.

Such an optimization may or may not improve compression.

An optimizer must not use information unavailable to the decoder unless its decisions are stored in the encoded representation.

Avoid exhaustive search over long sequences; begin with bounded small fixtures and exact bit accounting.

Do not resurrect old ApexTrace fitting until the basic cost model is sound.

### 17.5 Joint seed block experiment

Take a short sequence of target byte ranks at consecutive indices.

Use M5 joint inversion to determine whether one shared seed exists.

If it does, verify the complete block using the forward model.

Record the total seed interval size and deterministic witness.

Compare a stored 32-bit seed plus metadata to the original block size.

The proposed capacity theorem predicts very limited coverage of arbitrary blocks at fixed indices.

Do not cherry-pick only reachable examples when reporting general viability.

Use reachable, unreachable, structured and random inputs.

The experiment may show that shared seeds are useful only for highly structured data.

### 17.6 Suggested minimal data cases

All 256 one-byte values.

All 65,536 two-byte combinations, if practical for the isolated mapping tests.

Empty input.

Single zero byte.

Repeated zero bytes.

Repeated maximum bytes.

Alternating two byte values.

Increasing byte ramp 0..255.

Short ASCII text such as K8DNZ.

A deterministic generated pseudo-random fixture with an explicitly specified algorithm and seed, not system randomness.

A rank sequence taken from the known 255-tick model.

A deliberately impossible same-index constraint sequence.

A period-equivalent conflicting constraint sequence.

A large-index valid sequence near the u64 clock boundary.

Do not use personal documents or arbitrary external corpora for the first proof.

### 17.7 Decode requirements

Every successful representation must have a deterministic decoder.

The decoder receives only the descriptor and the specified shared model implementation.

The original target is not available to the decoder.

The decoder validates ranks, indices, lengths, model identifier and overflow.

The decoded byte count must equal the original count.

The decoded bytes must match exactly, not approximately or by only a hash inside the decoder.

Verify equality externally with `cmp` or equivalent and optionally a SHA-256 check.

The target should be absent from the decoder's clean directory for standalone experiments.

Do not call a representation successful if its reconstruction depends on retained target bytes that were not counted.

---

## 18. M5.5 — Exact bit-cost ledger

### 18.1 Mandatory accounting categories

Define an input byte length and an exact decoded byte count.

Count every bit or byte necessary to reconstruct the original data:

- Model/version identifier, if not fixed by the agreed protocol.
- Recipe descriptor or named recipe identifier.
- Seed or seed-selection code.
- Starting emission index or index schedule.
- Timing addresses or gaps.
- Number of symbols or original byte length.
- Mapping/alphabet identifier.
- Mode/fallback flags.
- Block boundaries and lengths.
- Alignment/padding bits.
- Any dictionaries or fitted tables not universally shared.
- Corrections and residual symbols.
- Any checksums or integrity metadata included in the actual format.
- Header/trailer/length encodings.

Separate fixed shared decoder code from per-file payload.

If a learned or target-specific model is required, its stored representation is part of the payload.

If a model is pre-shared, describe its assumptions and version explicitly.

Do not exclude overhead simply because it is small on a large example.

### 18.2 Baseline arithmetic

For m input bytes:

```text
raw input bits = 8*m
RGB pair bits = 48*m
11-bit full-alphabet rank bits = 11*m
12-bit independent address bits = 12*m
per-symbol seed bits = 32*m
```

These are payload-only calculations.

If addresses are packed into bytes, actual serialized bytes are `ceil(12*m/8)` plus required overhead.

If a block uses a single 32-bit seed, its seed cost is 32 bits regardless of how many possible seeds fit its constraints.

A theoretically efficient selection among distinct reachable sequences can be encoded in `ceil(log2(B))` bits for a fixed length and fixed recipe, provided a real canonical rank/unrank procedure exists.

A counting theorem alone does not supply that encoder or decoder.

Do not report fractional bit capacities as literal serialized size.

### 18.3 Example ledger schema (proposed)

```text
input_bytes
output_bytes
header_bytes
recipe_bytes
seed_bytes
index_bytes
length_bytes
mode_bytes
correction_bytes
padding_bits
other_bytes
encoded_total_bytes
decoded_exact
```

Avoid double-counting bits that are already included in a packed field.

Define whether total includes padding, file format and metadata.

If the experiment remains an in-memory representation, report theoretical payload and estimated format separately; do not call it a measured encoded file size.

### 18.4 Comparison methods

Compare each representation with storing the original bytes directly.

Compare a canonical rank representation with a timing-address representation.

Compare one shared seed with independent per-symbol seeds.

Compare a direct repeated-pattern descriptor with a Cadence descriptor for generated periodic data.

When Phase IV/V begins, compare to simple conventional baselines and the existing Zstandard dependency under explicitly defined settings.

Do not invoke investment/financial terminology such as profit factor for compression quality.

Report reconstruction correctness, actual byte count, encode/decode runtime and memory use separately.

Include negative results and worst cases.

### 18.5 Criteria for progression

M5 can be successful even if every tested arbitrary-input timing representation expands data.

Its purpose is to discover the actual constraints and viable research directions.

Only proceed to a production codec if a reversible mapping is well-defined and a plausible structure-exploitation hypothesis has evidence.

If shared-seed capacity is too small, explore other mathematically justified channels in a separate versioned experiment, not by silently altering fixed-v1.

Possible later channels include structured index schedules, varying valid cycle parameters, or richer fields, but each must have exact information accounting.

No optimization target should override the fidelity and verification requirements of the accepted reference model.

---

## 19. M6 — Verification and performance benchmarks

**Status:** pending; no benchmark results should be implied from unit test times.

### 19.1 Goals

Verify release-mode mathematics and reproducibility independently of the sequential CLI proof.

Measure actual performance of the state machine, M1, M2, M3, M4 and M5.

Measure the cost of direct access versus sequential simulation at feasible elapsed tick counts.

Measure single-target inversion versus exhaustive search over a period.

Measure shared-seed intersection versus any independent bounded verification method.

Record build configuration and hardware context.

Keep benchmark logic out of deterministic outputs and out of the mathematical core unless a minimal harness is justified.

### 19.2 Release tests

```bash
unset UPDATE_GOLDENS
cargo test --release -p k8dnz-core --lib vision -- --nocapture
cargo test --release -p k8dnz-core --test vision_cycle
cargo test --release -p k8dnz-cli --bin vision
cargo test --release -p k8dnz-cli --test vision_cli
cargo test --release -p k8dnz-core --test cadence_ticks_stable --test golden_stream
```

This exact later-math release suite has not yet been observed passing in the available logs.

Use debug and release tests to catch accidental overflow differences.

Repeat the clean-directory binary proof after any changes affecting the reference simulator.

### 19.3 Benchmark methodology

Prefer a small Rust benchmark harness using existing standard-library facilities and no new dependencies initially.

Use `std::time::Instant` only in the benchmark layer, not the deterministic core.

Use `std::hint::black_box` where necessary to prevent optimization from eliminating the tested computations.

Separate compilation from execution time.

Warm up benchmark paths.

Run repeated batches and record the distribution, not a single lucky measurement.

Specify the actual number of successful operations measured.

Avoid measuring stdout formatting or disk I/O when comparing core arithmetic.

Measure output writing separately when evaluating the full CLI.

Consume result values so the optimizer cannot remove unused computations.

Use fixed deterministic inputs, including successful and unsuccessful paths.

Report that time measurements depend on system load, compiler and hardware.

### 19.4 Proposed benchmark matrix

| Operation | Inputs | Comparison |
|---|---|---|
| M1 alignment | Reference, no-hit, near-Q contact | Sequential up to feasible grid bounds |
| M2 record_at | Small, medium, huge ticks | Sequential same reachable tick for small/medium |
| M2 emission_at | 1, 1000, billionth, max | Direct vs sequential where practical |
| M3 analyze_period | P=1,16,1024,4096 | Work scales with sampled period |
| M4 inverse_emissions | Reachable, unreachable, all ranks | Full forward period scan |
| M4 seed_interval | Representative ranks, large indices | Boundary oracle, not 2^32 brute force |
| M5 joint inversion | 0,1,2,8,128,4096 constraints | Expected linear work in constraints |
| M5 sequence count | Prefix and arbitrary index sets | Bounded independent boundary sweep |

Do not try to execute 4.29 billion sequential steps just to prove a closed-form performance claim.

Use exact operation counts or extrapolations labeled as estimates for infeasible cases.

### 19.5 Cross-platform reproducibility

The supplied proof is on the user's Intel Mac.

Future tests on ARM64 macOS, Linux and Windows would strengthen portability evidence.

Use the same seed, reference vectors and explicit version.

Compare exact bytes and checksums.

Do not assume fixed-point arithmetic alone proves identical serialization across all architectures if future code writes native-endian values.

Choose explicit endianness for any future binary descriptor format.

No platform-specific behavior should enter the core phase or field computations.

### 19.6 Final phase-II research report

At the end of M6, summarize:

- Which forward and inverse equations have been verified.
- Which sequence-capacity predictions have been confirmed or falsified.
- Exact reachable alphabet and sequence constraints.
- Verified timing and seed equivalence classes.
- Actual runtime measurements and benchmark environment.
- Actual source size separated into production and tests where feasible.
- New and existing test counts.
- Remaining errors, warnings and untested cases.
- Whether any proposed reversible representation reduces stored data on meaningful inputs.
- Which later codec experiments are justified by evidence.

Do not claim mathematical novelty without appropriate comparison with established modular dynamics, quantized phase systems and coding theory.

---

## 20. Later roadmap, boundaries and session restart checklist

### 20.1 Phase roadmap

| Phase | Scope | Status |
|---|---|---|
| I | Vision reconstruction | Accepted reference; renderer deferred |
| II | Mathematical discovery M1–M6 | M1–M4 verified, M5/M6 pending |
| III | Information representation | Preliminary planning only |
| IV | Experimental reversible codec | Not begun for the new reference |
| V | Compression/performance evaluation | Not begun for the new reference |

Some elementary representation experiments are planned within M5 to guide Phase III; this is not a declaration that a complete codec phase has begun.

### 20.2 Candidate future research questions

Can a more general color field expand the alphabet without violating the accepted spatial mechanism?

Which field changes are faithful to the account versus additional engineering inventions?

Can a valid sequence of varying cycle durations encode useful structured differences?

What is the exact storage cost of specifying such durations?

Can inverse solutions be represented by a compact canonical selection rule?

Can independently addressable emissions support a useful random-access data representation?

How much redundancy exists in the complete timing stream, not just color bytes?

Do any real source distributions align with reachable Cadence sequences more naturally than standard prediction baselines?

What residual cost is required for unrepresentable sequences?

Can a restricted-domain codec be useful even if general-purpose compression is not?

These are research questions, not established capabilities.

### 20.3 Risk register

| Risk | Mitigation |
|---|---|
| Treating emitted RGB bytes as independent data | Use exact rank cardinality and sequence capacity |
| Counting a long clock domain as new entropy | Distinguish period, index, alphabet and descriptor cost |
| Mistaking generated data for compressed input | Require independent decode of preexisting target bytes |
| Redundant timing/seed parameter searches | Exploit modulo-4096 and half-turn equivalences |
| Off-by-one at emission boundary | Preserve one-based index and `(tick-1)` cycle convention |
| u32 overflow representing Q | Use u64 for modulus, endpoints and counts |
| Signed/unsigned modular error | Use explicit wrapping phase arithmetic |
| Empty versus invalid versus non-emitting ambiguity | Document and test result variants |
| Seed interval crossing zero | Split into canonical linear spans |
| Incorrect early return masking invalid inputs | Choose and document validation policy |
| Hidden target dependency | Decode in fresh directory; count every descriptor byte |
| Golden fixture overwrite | Unset UPDATE_GOLDENS; never auto-regenerate |
| Refactoring old modules during M5 | Limit edits to new math module and exports |
| Overengineering interval sets or CLI | Implement the minimal current-field solver first |
| Duplicated field constants drift | Keep current formulas explicit; test any shared-contract changes |
| Assuming archived source is live source | Request latest source bundle or inspect local files |
| Unverified claims about speed | Use controlled release benchmarks |
| Unverified claims about novelty | Research established literature only when needed |
| Confusing user visual acceptance with completed renderer | Keep Patch 4 deferred status explicit |

### 20.4 Next-session startup checklist

- [ ] Attach this carryover file.
- [ ] Attach a fresh source bundle if the current project can generate one without Git.
- [ ] Confirm current project path.
- [ ] Confirm Rust/Cargo versions if changed.
- [ ] Inspect the current math module exports and M4 declarations.
- [ ] Confirm no M5 file already exists before creating it.
- [ ] Keep Git/GitHub operations suspended.
- [ ] Keep Python out of implementation and scripts.
- [ ] Unset UPDATE_GOLDENS.
- [ ] Re-run the 78-test targeted baseline if needed.
- [ ] Prefer a fresh complete workspace run before finalizing the next milestone.
- [ ] Begin with canonical seed span intersection.
- [ ] Implement shared-seed constraints with explicit result semantics.
- [ ] Verify concrete fixtures in Section 15.
- [ ] Independently test the capacity deduction in Section 16.
- [ ] Add minimal representation and storage ledger experiments only after the math passes.
- [ ] Preserve all prior reference output bytes.
- [ ] Record new tests, exact observed results, and unresolved questions.
- [ ] Update the carryover rather than restarting the research plan.

### 20.5 End-of-session record template

```text
Session date:
Patch completed:
Files added:
Files changed:
Production lines added:
Test lines added:
New dependencies:
Targeted test results:
Workspace test results:
Release test results:
Reference checksum:
New mathematical deductions:
Deductions verified independently:
Negative results:
Known issues:
User decisions:
Next smallest patch:
```

### 20.6 Final conclusion for the December 12 session

The vision has been reconstructed in deterministic integer mathematics.

The core produces ordered color pairs only after exact lower and upper gates.

The forward trajectory and emission function can be addressed directly.

The sampled field period and complete alphabet are understood for the current model.

The inverse solver calculates matching indices and seed intervals exactly without broad searches.

All 78 targeted tests passed after M4.

The next mathematical frontier is not generating more colors, but determining how many desired sequences can be jointly represented and at what actual storage cost.

The correct next task is M5, beginning with shared-seed interval intersections.

Preserve simplicity, testability and the original model.

No general-purpose compression result has yet been established.

---

## Appendix A — Exact historical core source reference (post-Patch 2)

The following six source sections are extracted verbatim from `codebundle(1).md`, generated 2026-12-12T19:46:31Z. They provide the base engine and end-to-end tests that later mathematical patches used as their reference.

**Important:** These are archived historical sections, not a fresh post-M4 source export. In particular, the archived `vision/mod.rs` lacks the later `pub mod math;` addition. Do not replace the current module file with that older copy. Do not overwrite any live source solely from this appendix.

The M1–M4 API and algorithms are documented in Sections 8–11. Those later files were supplied in prior conversation responses and successfully tested on the user's Mac, but their exact current local bytes have not been included in an updated bundle.

## crates/k8dnz-core/src/vision/dynamics.rs

```rust
use super::emission::sample_pair;
use super::recipe::{VisionError, VisionRecipe};

use crate::fixed::{math::turn32_dist, turn32::Turn32};

use crate::signal::token::RgbPairToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Free,
    Climb,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MotionEvent {
    Initial,
    Advance,

    Transfer {
        incoming_a: Turn32,
        incoming_c: Turn32,
    },

    Emit {
        pair: RgbPairToken,
    },

    RimMiss,
}

impl MotionEvent {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::RimMiss)
    }

    pub fn pair(self) -> Option<RgbPairToken> {
        match self {
            Self::Emit { pair } => Some(pair),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TickRecord {
    pub tick: u64,
    pub cycle: u64,
    pub stage: Stage,

    pub a: Turn32,
    pub c: Turn32,

    pub climb_step: Option<u32>,
    pub total_climb_steps: u32,

    pub event: MotionEvent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Free { a: Turn32, c: Turn32 },

    Climb { shared: Turn32, j: u32 },
}

impl State {
    fn initial(recipe: VisionRecipe) -> Self {
        Self::Free {
            a: recipe.a0,
            c: recipe.c0,
        }
    }

    fn record(
        self,
        tick: u64,
        cycle: u64,
        total_climb_steps: u32,
        event: MotionEvent,
    ) -> TickRecord {
        let (stage, a, c, climb_step) = match self {
            Self::Free { a, c } => (Stage::Free, a, c, None),

            Self::Climb { shared, j } => (
                Stage::Climb,
                shared,
                shared.wrapping_add(Turn32::HALF),
                Some(j),
            ),
        };

        TickRecord {
            tick,
            cycle,
            stage,
            a,
            c,
            climb_step,
            total_climb_steps,
            event,
        }
    }
}

#[derive(Clone, Debug)]
pub struct VisionMachine {
    recipe: VisionRecipe,
    seed: u32,

    state: State,
    last: TickRecord,

    emissions: u64,
}

fn lower_contact(a: Turn32, c: Turn32, epsilon: u32) -> bool {
    epsilon < (1 << 30)
        && turn32_dist(a, Turn32::ZERO).0 <= epsilon
        && turn32_dist(c, Turn32::HALF).0 <= epsilon
}

impl VisionMachine {
    pub fn new(recipe: VisionRecipe, seed: u32) -> Result<Self, VisionError> {
        recipe.validate()?;

        let state = State::initial(recipe);

        let last = state.record(0, 1, recipe.climb_steps, MotionEvent::Initial);

        Ok(Self {
            recipe,
            seed,
            state,
            last,
            emissions: 0,
        })
    }

    pub fn recipe(&self) -> VisionRecipe {
        self.recipe
    }

    pub fn seed(&self) -> u32 {
        self.seed
    }

    pub fn emissions(&self) -> u64 {
        self.emissions
    }

    pub fn snapshot(&self) -> TickRecord {
        self.last
    }

    pub fn step(&mut self) -> Result<TickRecord, VisionError> {
        if self.last.event.is_terminal() {
            return Err(VisionError::Finished);
        }

        let next_tick = self
            .last
            .tick
            .checked_add(1)
            .ok_or(VisionError::ClockOverflow)?;

        // Every emission consumes at least one tick.
        // Therefore this cannot overflow before the clock.
        let cycle = self.emissions + 1;

        let (observed, event) = match self.state {
            State::Free { a, c } => {
                let a = a.wrapping_add(self.recipe.v_a);
                let c = c.wrapping_sub(self.recipe.v_c);

                if lower_contact(a, c, 0) {
                    (
                        State::Climb {
                            shared: Turn32::HALF,
                            j: 0,
                        },
                        MotionEvent::Transfer {
                            incoming_a: a,
                            incoming_c: c,
                        },
                    )
                } else {
                    (State::Free { a, c }, MotionEvent::Advance)
                }
            }

            State::Climb { shared, j } => {
                let j = j + 1;

                let shared = shared.wrapping_add(self.recipe.v_l);

                let observed = State::Climb { shared, j };

                let event = if j != self.recipe.climb_steps {
                    MotionEvent::Advance
                } else if shared == Turn32::ZERO || shared == Turn32::HALF {
                    let a = shared;

                    let c = shared.wrapping_add(Turn32::HALF);

                    let pair = sample_pair(a, c, j, self.recipe.climb_steps, next_tick, self.seed)
                        .ok_or(VisionError::ZeroClimbSteps)?;

                    MotionEvent::Emit { pair }
                } else {
                    MotionEvent::RimMiss
                };

                (observed, event)
            }
        };

        let record = observed.record(next_tick, cycle, self.recipe.climb_steps, event);

        self.last = record;

        if event.pair().is_some() {
            self.emissions += 1;

            self.state = State::initial(self.recipe);
        } else {
            self.state = observed;
        }

        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::recipe::U;

    #[test]
    fn vision_lower_window_wraps_and_checks_both_points() {
        let h = Turn32::HALF.0;

        assert!(lower_contact(Turn32(u32::MAX), Turn32(h + 1), 1));

        assert!(!lower_contact(Turn32(u32::MAX - 1), Turn32(h + 1), 1));

        assert!(!lower_contact(Turn32(u32::MAX), Turn32(h + 2), 1));

        assert!(!lower_contact(Turn32(u32::MAX), Turn32(h), 0));

        assert!(lower_contact(Turn32::ZERO, Turn32::HALF, 0));

        assert!(!lower_contact(Turn32::HALF, Turn32::ZERO, 0));

        assert!(!lower_contact(Turn32::ZERO, Turn32::HALF, 1 << 30));
    }

    #[test]
    fn vision_shift_only_a_misses_entire_free_period() {
        let mut r = VisionRecipe::fixed_v1();

        r.a0 = r.a0.wrapping_add(r.v_a);

        let mut m = VisionMachine::new(r, 0).unwrap();
        let initial = m.snapshot();

        for t in 1..=256 {
            let s = m.step().unwrap();

            assert_eq!(s.tick, t);

            assert_eq!(s.stage, Stage::Free, "unexpected transfer at {t}");

            assert_eq!(s.event, MotionEvent::Advance);
            assert_eq!(s.event.pair(), None);
            assert_eq!(m.emissions(), 0);

            assert_eq!(s.a == Turn32::ZERO, t == 127);
            assert_eq!(s.c == Turn32::HALF, t == 128);
        }

        assert_eq!((m.snapshot().a, m.snapshot().c), (initial.a, initial.c));
    }

    #[test]
    fn vision_off_axis_rim_miss_is_terminal() {
        let mut r = VisionRecipe::fixed_v1();

        r.v_l = Turn32(3 * U + 1);

        let mut m = VisionMachine::new(r, 0).unwrap();

        for _ in 1..256 {
            let s = m.step().unwrap();

            assert!(!s.event.is_terminal());
            assert_eq!(s.event.pair(), None);
        }

        let s = m.step().unwrap();

        assert_eq!(s.tick, 256);
        assert_eq!(s.climb_step, Some(128));
        assert_eq!(s.a, Turn32(128));
        assert_eq!(s.c, Turn32(Turn32::HALF.0 + 128));

        assert_eq!(s.event, MotionEvent::RimMiss);
        assert_eq!(s.event.pair(), None);
        assert_eq!(m.emissions(), 0);

        assert_eq!(m.step(), Err(VisionError::Finished));
        assert_eq!(m.snapshot(), s);

        println!(
            "rim miss: tick={} a={} c={} emissions={}",
            s.tick,
            s.a.0,
            s.c.0,
            m.emissions()
        );
    }

    #[test]
    fn vision_shift_both_starts_moves_emission_one_tick_earlier() {
        let mut r = VisionRecipe::fixed_v1();

        r.a0 = r.a0.wrapping_add(r.v_a);
        r.c0 = r.c0.wrapping_sub(r.v_c);

        let mut m = VisionMachine::new(r, 0).unwrap();

        for t in 1..=255 {
            let s = m.step().unwrap();

            assert_eq!(s.tick, t);

            assert_eq!(matches!(s.event, MotionEvent::Transfer { .. }), t == 127);

            assert_eq!(s.event.pair().is_some(), t == 255);

            assert_ne!(s.event, MotionEvent::RimMiss);
        }

        let s = m.snapshot();

        assert_eq!((s.a, s.c), (Turn32::ZERO, Turn32::HALF));

        let bytes = s.event.pair().unwrap().to_bytes();

        assert_eq!(bytes, [0x00, 0xA2, 0xFF, 0xFF, 0x5D, 0x00]);

        assert_eq!(m.emissions(), 1);

        println!("shifted emission: tick={} bytes={:02X?}", s.tick, bytes);
    }

    #[test]
    fn vision_accepts_both_upper_diameter_orientations() {
        let mut r = VisionRecipe::fixed_v1();

        r.v_l = Turn32(2 * U);

        let mut m = VisionMachine::new(r, 0).unwrap();

        for _ in 1..256 {
            let s = m.step().unwrap();

            assert!(!s.event.is_terminal());
            assert_eq!(s.event.pair(), None);
        }

        let s = m.step().unwrap();

        assert_eq!((s.a, s.c), (Turn32::HALF, Turn32::ZERO));

        assert_eq!(
            s.event.pair().unwrap().to_bytes(),
            [0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF]
        );

        assert_eq!(m.emissions(), 1);
    }

    #[test]
    fn vision_clock_overflow_preserves_state() {
        let mut m = VisionMachine::new(VisionRecipe::fixed_v1(), 0).unwrap();

        m.last.tick = u64::MAX;

        let before = m.snapshot();
        let state = m.state;

        assert_eq!(m.step(), Err(VisionError::ClockOverflow));

        assert_eq!(m.snapshot(), before);
        assert_eq!(m.state, state);
        assert_eq!(m.emissions(), 0);
    }

    #[test]
    fn vision_invalid_recipes_are_rejected() {
        let r = VisionRecipe::fixed_v1();

        let mut bad = r;
        bad.v_a = Turn32::ZERO;

        assert_eq!(bad.validate(), Err(VisionError::InvalidVelocity));

        bad = r;
        bad.v_c = Turn32::ZERO;

        assert_eq!(bad.validate(), Err(VisionError::InvalidVelocity));

        bad = r;
        bad.v_l = Turn32::ZERO;

        assert_eq!(bad.validate(), Err(VisionError::InvalidVelocity));

        bad = r;
        bad.v_c = bad.v_a;

        assert_eq!(bad.validate(), Err(VisionError::InvalidVelocity));

        bad = r;
        bad.climb_steps = 0;

        assert_eq!(bad.validate(), Err(VisionError::ZeroClimbSteps));

        bad = r;
        bad.geometry.top_radius = bad.geometry.base_radius;

        assert_eq!(bad.validate(), Err(VisionError::InvalidGeometry));

        bad = r;
        bad.geometry.height = 0;

        assert_eq!(bad.validate(), Err(VisionError::InvalidGeometry));

        bad = r;
        bad.geometry.base_radius = 0;

        assert_eq!(bad.validate(), Err(VisionError::InvalidGeometry));
    }

    #[test]
    fn vision_grid16_matches_independent_modular_equations() {
        let scale = 1u32 << 28;

        let mut hits = 0;
        let mut misses = 0;

        for a in 0i32..16 {
            for c in 0i32..16 {
                for va in 1i32..=7 {
                    for vc in 1i32..=7 {
                        if va == vc {
                            continue;
                        }

                        let expected = (1i32..=16)
                            .find(|&t| {
                                (a + t * va).rem_euclid(16) == 0 && (c - t * vc).rem_euclid(16) == 8
                            })
                            .map(|t| t as u64);

                        let mut r = VisionRecipe::fixed_v1();

                        r.a0 = Turn32(a as u32 * scale);

                        r.c0 = Turn32(c as u32 * scale);

                        r.v_a = Turn32(va as u32 * scale);

                        r.v_c = Turn32(vc as u32 * scale);

                        let mut m = VisionMachine::new(r, 0).unwrap();

                        let mut actual = None;

                        for _ in 1..=16 {
                            let s = m.step().unwrap();

                            if matches!(s.event, MotionEvent::Transfer { .. }) {
                                actual = Some(s.tick);
                                break;
                            }
                        }

                        assert_eq!(actual, expected, "a={a} c={c} va={va} vc={vc}");

                        if actual.is_some() {
                            hits += 1;
                        } else {
                            misses += 1;
                        }
                    }
                }
            }
        }

        assert_eq!((hits, misses), (624, 10_128));

        println!(
            "grid16: {} cases; {hits} hits; {misses} misses",
            hits + misses
        );
    }

    #[test]
    fn vision_reset_preserves_landing_record_and_clock() {
        let r = VisionRecipe::fixed_v1();

        let mut m = VisionMachine::new(r, 0).unwrap();

        for _ in 0..256 {
            m.step().unwrap();
        }

        let landing = m.snapshot();

        assert_eq!(landing.tick, 256);
        assert_eq!(landing.cycle, 1);
        assert_eq!(landing.stage, Stage::Climb);
        assert_eq!(landing.climb_step, Some(128));

        assert!(landing.event.pair().is_some());
        assert!(!landing.event.is_terminal());
        assert_eq!(m.emissions(), 1);

        assert_eq!(m.state, State::initial(r));

        assert_eq!(m.snapshot(), landing);

        let next = m.step().unwrap();

        assert_eq!(next.tick, 257);
        assert_eq!(next.cycle, 2);
        assert_eq!(next.stage, Stage::Free);
        assert_eq!(next.event, MotionEvent::Advance);

        assert_eq!((next.a.0, next.c.0), (133 * U, 249 * U));

        assert_eq!(m.emissions(), 1);
        assert_eq!(m.snapshot(), next);
    }
}

```

---

## crates/k8dnz-core/src/vision/emission.rs

```rust
use super::field::color_at;

use crate::fixed::turn32::Turn32;
use crate::signal::token::RgbPairToken;

pub(super) fn sample_pair(
    a: Turn32,
    c: Turn32,
    j: u32,
    n: u32,
    tick: u64,
    seed: u32,
) -> Option<RgbPairToken> {
    let a = color_at(a, j, n, tick, seed)?;
    let c = color_at(c, j, n, tick, seed)?;

    Some(RgbPairToken { a, c })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_emission_reference_first_pair() {
        let pair = sample_pair(Turn32::ZERO, Turn32::HALF, 128, 128, 256, 0).unwrap();

        assert_eq!(pair.to_bytes(), [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00]);
    }

    #[test]
    fn vision_emission_preserves_dot_identity() {
        let normal = sample_pair(Turn32::ZERO, Turn32::HALF, 128, 128, 256, 0).unwrap();

        let swapped = sample_pair(Turn32::HALF, Turn32::ZERO, 128, 128, 256, 0).unwrap();

        assert_eq!(normal.a, swapped.c);
        assert_eq!(normal.c, swapped.a);

        assert_ne!(normal.to_bytes(), swapped.to_bytes());
    }

    #[test]
    fn vision_emission_does_not_invent_invalid_colors() {
        assert_eq!(sample_pair(Turn32::ZERO, Turn32::HALF, 0, 0, 256, 0), None);
    }
}

```

---

## crates/k8dnz-core/src/vision/field.rs

```rust
use crate::fixed::turn32::Turn32;
use crate::signal::token::Rgb;

const Q: u128 = 1u128 << 32;

const TIME_PERIOD: u64 = 4096;
const TIME_SPEED: u128 = 5;

pub fn color_at(phase: Turn32, j: u32, n: u32, tick: u64, seed: u32) -> Option<Rgb> {
    if n == 0 || j > n {
        return None;
    }

    let j = u128::from(j);
    let n = u128::from(n);

    let height_shift = (Q * j) / (4 * n);

    let time_shift = u128::from(tick % TIME_PERIOD) * TIME_SPEED * (Q / u128::from(TIME_PERIOD));

    let hue = (u128::from(phase.0) + height_shift + time_shift + u128::from(seed)) % Q;

    let brightness = 128 + (127 * j) / n;

    let scaled = 6 * hue;

    let sector = scaled / Q;
    let fraction = scaled % Q;

    let up = (brightness * fraction) / Q;

    let down = brightness - up;

    let b = brightness as u8;
    let up = up as u8;
    let down = down as u8;

    let color = match sector {
        0 => Rgb::new(b, up, 0),
        1 => Rgb::new(down, b, 0),
        2 => Rgb::new(0, b, up),
        3 => Rgb::new(0, down, b),
        4 => Rgb::new(up, 0, b),
        5 => Rgb::new(b, 0, down),
        _ => unreachable!(),
    };

    Some(color)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_field_six_sector_boundaries() {
        let expected = [
            Rgb::new(128, 0, 0),
            Rgb::new(128, 128, 0),
            Rgb::new(0, 128, 0),
            Rgb::new(0, 128, 128),
            Rgb::new(0, 0, 128),
            Rgb::new(128, 0, 128),
        ];

        for (sector, expected) in expected.into_iter().enumerate() {
            let phase = ((sector as u128 * Q + 5) / 6) as u32;

            assert_eq!(color_at(Turn32(phase), 0, 128, 0, 0), Some(expected));
        }
    }

    #[test]
    fn vision_field_rejects_invalid_height() {
        assert_eq!(color_at(Turn32::ZERO, 0, 0, 0, 0), None);

        assert_eq!(color_at(Turn32::ZERO, 129, 128, 0, 0), None);
    }

    #[test]
    fn vision_field_height_and_brightness() {
        let lower = color_at(Turn32::ZERO, 0, 128, 0, 0).unwrap();

        let middle = color_at(Turn32::ZERO, 64, 128, 0, 0).unwrap();

        let upper = color_at(Turn32::ZERO, 128, 128, 0, 0).unwrap();

        assert_eq!(lower, Rgb::new(128, 0, 0));
        assert_eq!(middle, Rgb::new(191, 143, 0));
        assert_eq!(upper, Rgb::new(128, 255, 0));
    }

    #[test]
    fn vision_field_wraps_without_discontinuity_in_phase() {
        let last = color_at(Turn32(u32::MAX), 0, 128, 0, 0).unwrap();

        let first = color_at(Turn32::ZERO, 0, 128, 0, 0).unwrap();

        assert_eq!(last, Rgb::new(128, 0, 1));
        assert_eq!(first, Rgb::new(128, 0, 0));

        assert_eq!(color_at(Turn32(u32::MAX), 0, 128, 0, 1), Some(first));
    }

    #[test]
    fn vision_field_time_period_is_exact() {
        let phase = Turn32(123_456_789);

        let initial = color_at(phase, 64, 128, 0, 42);

        assert_ne!(initial, color_at(phase, 64, 128, 256, 42));

        for tick in [0, 1, 255, 256, 4095, u64::MAX - 4096] {
            assert_eq!(
                color_at(phase, 64, 128, tick, 42),
                color_at(phase, 64, 128, tick + 4096, 42)
            );
        }
    }

    #[test]
    fn vision_field_opposite_colors_are_complementary() {
        for j in [0, 1, 32, 64, 127, 128] {
            let brightness = 128 + (127 * j) / 128;

            for phase in [0, 1, 123_456_789, 1 << 30, 1 << 31, u32::MAX] {
                for tick in [0, 1, 255, 256, 4095] {
                    for seed in [0, 42, u32::MAX] {
                        let a = Turn32(phase);
                        let c = a.wrapping_add(Turn32::HALF);

                        let x = color_at(a, j, 128, tick, seed).unwrap();

                        let y = color_at(c, j, 128, tick, seed).unwrap();

                        assert_eq!(u32::from(x.r) + u32::from(y.r), brightness);

                        assert_eq!(u32::from(x.g) + u32::from(y.g), brightness);

                        assert_eq!(u32::from(x.b) + u32::from(y.b), brightness);
                    }
                }
            }
        }
    }

    #[test]
    fn vision_field_handles_maximum_integer_inputs() {
        assert_eq!(
            color_at(Turn32(u32::MAX), u32::MAX, u32::MAX, u64::MAX, u32::MAX),
            color_at(Turn32(u32::MAX), 1, 1, 4095, u32::MAX)
        );
    }
}

```

---

## crates/k8dnz-core/src/vision/mod.rs

```rust
//! Fixed-frustum reconstruction.
//! Patch 2: motion, deterministic color field,
//! ordered RGB emission and continuous cycles.

mod dynamics;
mod emission;
mod field;
mod recipe;

pub use dynamics::{MotionEvent, Stage, TickRecord, VisionMachine};

pub use field::color_at;

pub use recipe::{Geometry, Section, VisionError, VisionRecipe};

```

---

## crates/k8dnz-core/src/vision/recipe.rs

```rust
use crate::fixed::turn32::Turn32;
use std::fmt;

pub(super) const U: u32 = 1 << 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry {
    pub base_radius: u32,
    pub top_radius: u32,
    pub height: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Section {
    pub radius_num: u64,
    pub height_num: u64,
    pub denominator: u32,
}

impl Geometry {
    pub fn centers_x(self) -> [i64; 3] {
        let r = i64::from(self.base_radius);

        [-2 * r, 0, 2 * r]
    }

    pub fn section(self, j: u32, n: u32) -> Option<Section> {
        if n == 0 || j > n || !self.valid() {
            return None;
        }

        let radius_num = u64::from(self.base_radius) * u64::from(n - j)
            + u64::from(self.top_radius) * u64::from(j);

        Some(Section {
            radius_num,
            height_num: u64::from(self.height) * u64::from(j),
            denominator: n,
        })
    }

    fn valid(self) -> bool {
        self.base_radius > 0 && self.top_radius > self.base_radius && self.height > 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionRecipe {
    pub(super) geometry: Geometry,
    pub(super) a0: Turn32,
    pub(super) c0: Turn32,
    pub(super) v_a: Turn32,
    pub(super) v_c: Turn32,
    pub(super) v_l: Turn32,
    pub(super) climb_steps: u32,
}

impl VisionRecipe {
    pub const ID: &'static str = "fixed-v1";

    pub const fn fixed_v1() -> Self {
        Self {
            geometry: Geometry {
                base_radius: 128,
                top_radius: 256,
                height: 640,
            },

            a0: Turn32::HALF,
            c0: Turn32::ZERO,

            v_a: Turn32(5 * U),
            v_c: Turn32(7 * U),
            v_l: Turn32(3 * U),

            climb_steps: 128,
        }
    }

    pub fn geometry(self) -> Geometry {
        self.geometry
    }

    pub fn climb_steps(self) -> u32 {
        self.climb_steps
    }

    pub(super) fn validate(self) -> Result<(), VisionError> {
        if !self.geometry.valid() {
            return Err(VisionError::InvalidGeometry);
        }

        if self.v_a == Turn32::ZERO
            || self.v_c == Turn32::ZERO
            || self.v_l == Turn32::ZERO
            || self.v_a == self.v_c
        {
            return Err(VisionError::InvalidVelocity);
        }

        if self.climb_steps == 0 {
            return Err(VisionError::ZeroClimbSteps);
        }

        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisionError {
    InvalidGeometry,
    InvalidVelocity,
    ZeroClimbSteps,
    ClockOverflow,
    Finished,
}

impl fmt::Display for VisionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidGeometry => "invalid fixed frustum geometry",

            Self::InvalidVelocity => "zero velocity or equal free-orbit speeds",

            Self::ZeroClimbSteps => "climb requires at least one step",

            Self::ClockOverflow => "vision tick counter overflow",

            Self::Finished => "motion attempt has already ended",
        })
    }
}

impl std::error::Error for VisionError {}

```

---

## crates/k8dnz-core/tests/vision_cycle.rs

```rust
use std::collections::HashSet;

use k8dnz_core::fixed::turn32::Turn32;

use k8dnz_core::vision::{color_at, MotionEvent, Stage, TickRecord, VisionMachine, VisionRecipe};

const U: u32 = 1 << 24;

fn trace(seed: u32) -> Vec<TickRecord> {
    let mut m = VisionMachine::new(VisionRecipe::fixed_v1(), seed).unwrap();

    let mut records = vec![m.snapshot()];

    for _ in 0..256 {
        records.push(m.step().unwrap());
    }

    assert_eq!(m.emissions(), 1);
    assert_eq!(m.snapshot(), records[256]);

    records
}

#[test]
fn reference_cycle_matches_every_free_and_climb_position() {
    let recipe = VisionRecipe::fixed_v1();
    let g = recipe.geometry();

    assert_eq!((g.base_radius, g.top_radius, g.height), (128, 256, 640));

    assert_eq!(g.centers_x(), [-256, 0, 256]);
    assert_eq!(recipe.climb_steps(), 128);

    let mut m = VisionMachine::new(recipe, 0).unwrap();

    let mut records = vec![m.snapshot()];

    for _ in 0..256 {
        records.push(m.step().unwrap());

        assert_eq!(m.recipe().geometry(), g);
    }

    assert_eq!(records.len(), 257);
    assert_eq!(records[0].event, MotionEvent::Initial);

    assert_eq!((records[0].a, records[0].c), (Turn32::HALF, Turn32::ZERO));

    for (t, s) in records.iter().enumerate() {
        assert_eq!(s.tick, t as u64);
        assert_eq!(s.cycle, 1);
        assert_eq!(s.total_climb_steps, 128);

        assert_eq!(s.event.pair().is_some(), t == 256);

        assert!(!s.event.is_terminal());

        if t < 128 {
            assert_eq!(s.stage, Stage::Free, "tick={t}");
            assert_eq!(s.climb_step, None);

            assert_eq!(s.a.0, ((128 + 5 * t as u32) % 256) * U, "tick={t}");

            assert_eq!(
                s.c.0,
                ((-7 * t as i32).rem_euclid(256) as u32) * U,
                "tick={t}"
            );

            if t > 0 {
                assert_eq!(s.event, MotionEvent::Advance);

                assert_eq!(s.a.0.wrapping_sub(records[t - 1].a.0), 5 * U);

                assert_eq!(records[t - 1].c.0.wrapping_sub(s.c.0), 7 * U);
            }
        } else {
            let j = (t - 128) as u32;

            assert_eq!(s.stage, Stage::Climb);
            assert_eq!(s.climb_step, Some(j));

            assert_eq!(s.a.0, ((128 + 3 * j) % 256) * U, "tick={t}");

            assert_eq!(s.c.0, ((3 * j) % 256) * U, "tick={t}");

            assert_eq!(s.c.0.wrapping_sub(s.a.0), Turn32::HALF.0);

            if j > 0 {
                assert_eq!(s.a.0.wrapping_sub(records[t - 1].a.0), 3 * U);

                assert_eq!(s.c.0.wrapping_sub(records[t - 1].c.0), 3 * U);
            }

            let section = g.section(j, 128).unwrap();

            assert_eq!(section.denominator, 128);

            assert_eq!(section.radius_num, u64::from(128 + j) * 128);

            assert_eq!(section.height_num, u64::from(5 * j) * 128);

            if j > 0 && j < 128 {
                assert_eq!(s.event, MotionEvent::Advance);
            }
        }
    }

    let transfer = records[128];

    assert_eq!(
        transfer.event,
        MotionEvent::Transfer {
            incoming_a: Turn32::ZERO,
            incoming_c: Turn32::HALF,
        }
    );

    assert_eq!((transfer.a, transfer.c), (Turn32::HALF, Turn32::ZERO));

    let r = i64::from(g.base_radius);
    let [ax, bx, cx] = g.centers_x();

    assert_eq!(ax + r, bx - r);
    assert_eq!(cx - r, bx + r);

    assert_eq!((ax + r, cx - r), (-128, 128));

    assert_eq!(records[255].event, MotionEvent::Advance);

    let landing = records[256];

    assert_eq!((landing.a, landing.c), (Turn32::ZERO, Turn32::HALF));

    assert_eq!(
        landing.event.pair().unwrap().to_bytes(),
        [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00]
    );

    assert_eq!(128u64 * u64::from(3 * U) % u64::from(Turn32::HALF.0), 0);

    assert_eq!(
        records
            .iter()
            .filter(|s| { matches!(s.event, MotionEvent::Transfer { .. }) })
            .count(),
        1
    );

    assert_eq!(
        records.iter().filter(|s| s.event.pair().is_some()).count(),
        1
    );

    assert_eq!(m.emissions(), 1);

    println!(
        "tick stage a_raw c_raw climb_step \
         radius_num height_num denominator event"
    );

    for t in [0, 1, 32, 96, 127, 128, 129, 160, 192, 224, 255, 256] {
        let s = records[t];

        let section = g.section(s.climb_step.unwrap_or(0), 128).unwrap();

        println!(
            "{} {:?} {} {} {:?} {} {} {} {:?}",
            s.tick,
            s.stage,
            s.a.0,
            s.c.0,
            s.climb_step,
            section.radius_num,
            section.height_num,
            section.denominator,
            s.event
        );
    }
}

#[test]
fn equal_local_phases_at_tick_32_do_not_release() {
    let s = trace(0)[32];

    assert_eq!((s.a.0, s.c.0), (32 * U, 32 * U));

    assert_eq!((s.stage, s.event), (Stage::Free, MotionEvent::Advance));

    assert_eq!(s.event.pair(), None);
}

#[test]
fn equal_local_phases_at_tick_96_do_not_release() {
    let s = trace(0)[96];

    assert_eq!((s.a.0, s.c.0), (96 * U, 96 * U));

    assert_eq!((s.stage, s.event), (Stage::Free, MotionEvent::Advance));

    assert_eq!(s.event.pair(), None);
}

#[test]
fn replay_is_exact_and_seed_does_not_change_motion() {
    let first = trace(0);
    let repeated = trace(0);

    assert_eq!(first, repeated);

    let shifted = trace(Turn32::HALF.0);

    for (x, y) in first.iter().zip(shifted.iter()) {
        assert_eq!(x.event.pair().is_some(), y.event.pair().is_some());

        if x.event.pair().is_some() {
            assert_eq!(
                *x,
                TickRecord {
                    event: x.event,
                    ..*y
                }
            );

            assert_ne!(x.event, y.event);
        } else {
            assert_eq!(x, y);
        }
    }

    let m = VisionMachine::new(VisionRecipe::fixed_v1(), u32::MAX).unwrap();

    assert_eq!(m.seed(), u32::MAX);
}

#[test]
fn geometry_preserves_exact_fractional_sections() {
    let g = VisionRecipe::fixed_v1().geometry();

    let s = g.section(1, 3).unwrap();

    assert_eq!((s.radius_num, s.height_num, s.denominator), (512, 640, 3));

    assert_eq!(g.section(1, 3), Some(s));

    assert_eq!(g.section(0, 0), None);
    assert_eq!(g.section(4, 3), None);
}

#[test]
fn seventeen_cycles_preserve_motion_and_field_period() {
    let recipe = VisionRecipe::fixed_v1();
    let geometry = recipe.geometry();

    let reference = trace(0);

    let mut m = VisionMachine::new(recipe, 0).unwrap();

    let mut pairs = Vec::new();
    let mut transfers = 0u64;

    for tick in 1u64..=(17 * 256) {
        let s = m.step().unwrap();

        let local_tick = ((tick - 1) % 256 + 1) as usize;

        let expected_cycle = (tick - 1) / 256 + 1;

        let expected = reference[local_tick];

        assert_eq!(s.tick, tick);
        assert_eq!(s.cycle, expected_cycle);
        assert_eq!(s.stage, expected.stage);
        assert_eq!(s.a, expected.a);
        assert_eq!(s.c, expected.c);

        assert_eq!(s.climb_step, expected.climb_step);

        assert_eq!(s.total_climb_steps, expected.total_climb_steps);

        assert_eq!(m.recipe().geometry(), geometry);

        if local_tick != 256 {
            assert_eq!(s.event, expected.event);
        }

        if matches!(s.event, MotionEvent::Transfer { .. }) {
            transfers += 1;
            assert_eq!(local_tick, 128);
        }

        assert_eq!(s.event.pair().is_some(), local_tick == 256);

        if let Some(pair) = s.event.pair() {
            let bytes = pair.to_bytes();

            pairs.push(bytes);

            println!("pair={} tick={} bytes={:02X?}", pairs.len(), tick, bytes);
        }

        assert_eq!(m.emissions(), tick / 256);
        assert_eq!(m.snapshot(), s);
    }

    assert_eq!(transfers, 17);
    assert_eq!(pairs.len(), 17);

    assert_eq!(pairs[0], [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00]);

    assert_eq!(pairs[1], [0xFF, 0x00, 0xC0, 0x00, 0xFF, 0x3F]);

    assert_eq!(pairs[2], [0xE0, 0xFF, 0x00, 0x1F, 0x00, 0xFF]);

    assert_eq!(pairs[3], [0x00, 0xFF, 0xFF, 0xFF, 0x00, 0x00]);

    assert_eq!(pairs[15], [0x80, 0xFF, 0x00, 0x7F, 0x00, 0xFF]);

    assert_eq!(pairs[16], pairs[0]);

    let unique: HashSet<[u8; 6]> = pairs[..16].iter().copied().collect();

    assert_eq!(unique.len(), 16);

    println!(
        "period: {} distinct pairs; \
         pair 17 repeats pair 1",
        unique.len()
    );
}

#[test]
fn emission_colors_match_independent_surface_samples() {
    for seed in [0, 1, 42, Turn32::HALF.0, u32::MAX] {
        let mut m = VisionMachine::new(VisionRecipe::fixed_v1(), seed).unwrap();

        for _ in 0..1024 {
            let s = m.step().unwrap();

            if let Some(pair) = s.event.pair() {
                let j = s.climb_step.unwrap();
                let n = s.total_climb_steps;

                assert_eq!(j, n);

                assert_eq!(pair.a, color_at(s.a, j, n, s.tick, seed).unwrap());

                assert_eq!(pair.c, color_at(s.c, j, n, s.tick, seed).unwrap());
            }
        }

        assert_eq!(m.emissions(), 4);
    }
}

#[test]
fn half_turn_seed_swaps_colors_without_changing_timing() {
    let baseline = trace(0);
    let shifted = trace(Turn32::HALF.0);

    let a = baseline[256];
    let b = shifted[256];

    assert_eq!(a.tick, b.tick);
    assert_eq!(a.cycle, b.cycle);
    assert_eq!(a.a, b.a);
    assert_eq!(a.c, b.c);

    let original = a.event.pair().unwrap();
    let shifted = b.event.pair().unwrap();

    assert_eq!(original.a, shifted.c);
    assert_eq!(original.c, shifted.a);

    assert_eq!(shifted.to_bytes(), [0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF]);
}

```

---


## Appendix B — Selected actual terminal evidence

The following excerpts retain the evidence necessary to confirm the current milestone without copying thousands of lines of unrelated historical compiler warnings. They are excerpts, not complete logs.

### B.1 Latest M4 isolated test run

Source: `Pasted text(6).txt`, lines 26–44.

```text
running 9 tests
reference inverse: EmissionMatches { cycle_ticks: 256, period: 16, indices: [1] }
shifted inverse: EmissionMatches { cycle_ticks: 255, period: 4096, indices: [1331, 2253, 3840] }
matching absolute ticks: [339405, 574515, 979200]
test vision::math::inverse::tests::vision_inverse_invalid_pairs ... ok
test vision::math::inverse::tests::vision_inverse_clock_boundary ... ok
test vision::math::inverse::tests::vision_inverse_reference_recipe ... ok
test vision::math::inverse::tests::vision_inverse_shifted_recipe ... ok
test vision::math::inverse::tests::vision_inverse_unreachable_and_non_emitting ... ok
reference seed interval: SeedInterval { start: 4293212816, len: 2807169 }
test vision::math::inverse::tests::vision_inverse_wrapping_seed_interval ... ok
inverse alphabet: 1530 ranks and all boundaries matched
test vision::math::inverse::tests::vision_inverse_all_rank_boundaries ... ok
seed inversion: 6120 intervals; all boundary checks matched
test vision::math::inverse::tests::vision_inverse_seed_boundaries ... ok
inverse exhaustive: 198900 queries; 81910 matching indices
test vision::math::inverse::tests::vision_inverse_exhaustive_periods ... ok

test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 48 filtered out; finished in 0.60s
```

### B.2 Latest combined vision unit test run

Source: `Pasted text(6).txt`, lines 70–152.

Some parallel diagnostic lines are interleaved in the original output. This does not indicate a failed test.

```text
running 56 tests
test vision::dynamics::tests::vision_clock_overflow_preserves_state ... ok
rim miss: tick=256 a=128 c=2147483776 emissions=0
test vision::dynamics::tests::vision_accepts_both_upper_diameter_orientations ... shifted emission: tick=255 bytes=[00, A2, FF, FF, 5D, 00]
ok
test vision::dynamics::tests::vision_lower_window_wraps_and_checks_both_points ... ok
test vision::dynamics::tests::vision_invalid_recipes_are_rejected ... ok
test vision::dynamics::tests::vision_off_axis_rim_miss_is_terminal ... ok
test vision::dynamics::tests::vision_reset_preserves_landing_record_and_clock ... ok
test vision::dynamics::tests::vision_shift_both_starts_moves_emission_one_tick_earlier ... ok
test vision::dynamics::tests::vision_shift_only_a_misses_entire_free_period ... ok
test vision::emission::tests::vision_emission_does_not_invent_invalid_colors ... ok
test vision::emission::tests::vision_emission_preserves_dot_identity ... ok
test vision::emission::tests::vision_emission_reference_first_pair ... ok
test vision::field::tests::vision_field_handles_maximum_integer_inputs ... ok
test vision::field::tests::vision_field_height_and_brightness ... ok
test vision::field::tests::vision_field_rejects_invalid_height ... ok
test vision::field::tests::vision_field_six_sector_boundaries ... ok
test vision::field::tests::vision_field_time_period_is_exact ... ok
initial contact recurrence: Some(Alignment { first_tick: 4294967296, period: 4294967296 })
test vision::field::tests::vision_field_wraps_without_discontinuity_in_phase ... ok
test vision::field::tests::vision_field_opposite_colors_are_complementary ... ok
test vision::math::alignment::tests::vision_alignment_incompatible_contacts ... ok
maximum-period alignment: Some(Alignment { first_tick: 4294967295, period: 4294967296 })
test vision::math::alignment::tests::vision_alignment_initial_contact_uses_positive_tick ... ok
reference alignment: Some(Alignment { first_tick: 128, period: 256 })
test vision::math::alignment::tests::vision_alignment_near_maximum_period ... ok
test vision::math::alignment::tests::vision_alignment_rejects_invalid_recipe ... ok
test vision::math::alignment::tests::vision_alignment_reference_recipe ... ok
billionth emission: tick=256000000000 bytes=[80, FF, 00, 7F, 00, FF]
test vision::math::alignment::tests::vision_alignment_stationary_cases ... ok
test vision::math::alignment::tests::vision_alignment_unreachable_individual_contact ... ok
test vision::math::closed_form::tests::vision_closed_form_billionth_emission ... ok
last representable emission: index=72057594037927935 tick=18446744073709551360
long-orbit emission: tick=4294967423 bytes=[00, FF, 6D, FF, 00, 92]
test vision::math::closed_form::tests::vision_closed_form_clock_boundary ... ok
test vision::math::closed_form::tests::vision_closed_form_long_orbit ... ok
test vision::math::closed_form::tests::vision_closed_form_impossible_alignment ... ok
test vision::math::closed_form::tests::vision_closed_form_rejects_invalid_recipe ... ok
test vision::math::closed_form::tests::vision_closed_form_shifted_contact ... ok
test vision::math::closed_form::tests::vision_closed_form_swapped_landing ... ok
reference trajectory: 21760 advancing records matched
test vision::math::closed_form::tests::vision_closed_form_terminal_rim_miss ... ok
test vision::math::closed_form::tests::vision_closed_form_reference_trajectory ... ok
test vision::math::inverse::tests::vision_inverse_clock_boundary ... ok
reference inverse: EmissionMatches { cycle_ticks: 256, period: 16, indices: [1] }
inverse alphabet: 1530 ranks and all boundaries matched
test vision::math::inverse::tests::vision_inverse_invalid_pairs ... ok
test vision::math::inverse::tests::vision_inverse_reference_recipe ... ok
test vision::math::inverse::tests::vision_inverse_all_rank_boundaries ... ok
shifted inverse: EmissionMatches { cycle_ticks: 255, period: 4096, indices: [1331, 2253, 3840] }
matching absolute ticks: [339405, 574515, 979200]
test vision::math::inverse::tests::vision_inverse_shifted_recipe ... ok
test vision::math::inverse::tests::vision_inverse_unreachable_and_non_emitting ... ok
reference seed interval: SeedInterval { start: 4293212816, len: 2807169 }
test vision::math::inverse::tests::vision_inverse_wrapping_seed_interval ... ok
test vision::math::period::tests::vision_period_collision_is_not_repetition ... ok
engine comparison: 10752 cases; 624 hits; 10128 misses
equivalent schedules: 255 and 4351 ticks; 4096 identical ordered pairs
test vision::math::alignment::tests::vision_alignment_matches_motion_engine ... ok
test vision::math::period::tests::vision_period_equivalent_cycle_durations ... ok
grid16: 10752 cases; 624 hits; 10128 misses
test vision::dynamics::tests::vision_grid16_matches_independent_modular_equations ... ok
test vision::math::period::tests::vision_period_integer_boundaries ... ok
reference period: PeriodReport { cycle_ticks: 256, hue_period: 16, rgb_period: 16, recurrence_ticks: 4096, distinct_pairs: 16, repeated_samples: 0, multiplicity_histogram: {1: 16}, half_period_swaps: Some(true) }
test vision::math::period::tests::vision_period_non_emitting_recipes ... ok
test vision::math::period::tests::vision_period_reference_recipe ... ok
test vision::math::period::tests::vision_period_seed_and_landing_symmetry ... ok
shifted period: PeriodReport { cycle_ticks: 255, hue_period: 4096, rgb_period: 4096, recurrence_ticks: 1044480, distinct_pairs: 1530, repeated_samples: 2566, multiplicity_histogram: {2: 494, 3: 1036}, half_period_swaps: Some(true) }
test vision::math::period::tests::vision_period_shifted_recipe_full_alphabet ... ok
seed inversion: 6120 intervals; all boundary checks matched
test vision::math::inverse::tests::vision_inverse_seed_boundaries ... ok
test vision::math::period::tests::vision_period_repeats_beyond_first_period ... ok
alignment grid16: 65536 exact matches
test vision::math::alignment::tests::vision_alignment_exhaustive_grid16 ... ok
period analysis: 65 recipe/seed cases matched
test vision::math::period::tests::vision_period_all_power_of_two_periods ... ok
generalized trajectory comparison: 21504 recipes matched
test vision::math::closed_form::tests::vision_closed_form_generalized_grid ... ok
inverse exhaustive: 198900 queries; 81910 matching indices
test vision::math::inverse::tests::vision_inverse_exhaustive_periods ... ok

test result: ok. 56 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.81s
```

### B.3 Latest core integration suite

Source: `Pasted text(6).txt`, lines 177–187.

```text
running 8 tests
test geometry_preserves_exact_fractional_sections ... ok
test equal_local_phases_at_tick_32_do_not_release ... ok
test equal_local_phases_at_tick_96_do_not_release ... ok
test half_turn_seed_swaps_colors_without_changing_timing ... ok
test reference_cycle_matches_every_free_and_climb_position ... ok
test replay_is_exact_and_seed_does_not_change_motion ... ok
test emission_colors_match_independent_surface_samples ... ok
test seventeen_cycles_preserve_motion_and_field_period ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```

### B.4 Latest CLI unit suite

Source: `Pasted text(6).txt`, lines 1363–1367.

```text
running 2 tests
test tests::write_failure_is_propagated ... ok
test tests::flush_failure_is_propagated ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```

### B.5 Latest CLI integration suite

Source: `Pasted text(6).txt`, lines 3129–3140.

```text
running 9 tests
test default_run_emits_one_pair ... ok
test incomplete_multi_pair_run_preserves_prior_emission ... ok
test help_describes_available_arguments ... ok
test short_tick_budget_produces_no_pair ... ok
test exact_tick_budget_succeeds ... ok
test raw_stream_matches_all_reference_bytes ... ok
test seed_changes_colors_without_changing_timing ... ok
test invalid_arguments_are_rejected_without_output ... ok
test trace_is_complete_and_does_not_change_raw_bytes ... ok

test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.63s
```

### B.6 Latest legacy regression suite

Source: `Pasted text(6).txt`, lines 3163–3176.

```text
     Running tests/cadence_ticks_stable.rs (target/debug/deps/cadence_ticks_stable-db4d07cb595e10df)

running 1 test
test cadence_ticks_for_256_emissions_is_stable_default_tuned ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/golden_stream.rs (target/debug/deps/golden_stream-7a7fc293e487c352)

running 2 tests
test golden_first_32_tokens_stable_default_tuned ... ok
test golden_first_32_tokens_stable_baseline_shift0 ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s
```

### B.7 Patch 3 executable proof and historical line counts

Source: `Pasted text (2).txt`, lines 2396–2417.

```text
VISION V1 VERIFICATION PASSED
Debug/release equality: PASS
Trace independence: PASS
Clean-directory execution: PASS
Binary size: 96 bytes
SHA-256: e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
Short budget rejection: PASS
Exact budget acceptance: PASS
Proof directory: /var/folders/nw/36byqj_s4_v5bz8zd_w52_680000gn/T/tmp.NfZPmj5yGo
mymac@RustyOnionsDevNet K8DNZ % wc -l crates/k8dnz-core/src/vision/*.rs
wc -l crates/k8dnz-cli/src/bin/vision.rs
wc -l crates/k8dnz-core/tests/vision_cycle.rs
wc -l crates/k8dnz-cli/tests/vision_cli.rs
     545 crates/k8dnz-core/src/vision/dynamics.rs
      47 crates/k8dnz-core/src/vision/emission.rs
     154 crates/k8dnz-core/src/vision/field.rs
      14 crates/k8dnz-core/src/vision/mod.rs
     134 crates/k8dnz-core/src/vision/recipe.rs
     894 total
     287 crates/k8dnz-cli/src/bin/vision.rs
     376 crates/k8dnz-core/tests/vision_cycle.rs
     237 crates/k8dnz-cli/tests/vision_cli.rs
```

### B.8 Patch 3 actual human-readable stream

Source: `Pasted text(2).txt`, lines 5447–5462.

```text
pair=1 tick=256 a=00A0FF c=FF5F00
pair=2 tick=512 a=FF00C0 c=00FF3F
pair=3 tick=768 a=E0FF00 c=1F00FF
pair=4 tick=1024 a=00FFFF c=FF0000
pair=5 tick=1280 a=DF00FF c=20FF00
pair=6 tick=1536 a=FFBF00 c=0040FF
pair=7 tick=1792 a=00FF9F c=FF0060
pair=8 tick=2048 a=7F00FF c=80FF00
pair=9 tick=2304 a=FF5F00 c=00A0FF
pair=10 tick=2560 a=00FF3F c=FF00C0
pair=11 tick=2816 a=1F00FF c=E0FF00
pair=12 tick=3072 a=FF0000 c=00FFFF
pair=13 tick=3328 a=20FF00 c=DF00FF
pair=14 tick=3584 a=0040FF c=FFBF00
pair=15 tick=3840 a=FF0060 c=00FF9F
pair=16 tick=4096 a=80FF00 c=7F00FF
```

### B.9 All targeted test summaries by milestone

The first summary for each M1–M4 log is the isolated mathematical module test run. It is repeated within the complete vision unit test group. Totals of distinct targeted tests exclude that repetition.

#### Patch 3 — Pasted text(2).txt

```text
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.58s
test result: ok. 19 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.03s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
```

#### M1 — Pasted text(3).txt

```text
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 20 filtered out; finished in 0.08s
test result: ok. 28 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.08s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.58s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
```

#### M2 — Pasted text(4).txt

```text
test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 29 filtered out; finished in 0.19s
test result: ok. 38 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.20s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.61s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
```

#### M3 — Pasted text(5).txt

```text
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 39 filtered out; finished in 0.08s
test result: ok. 47 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.34s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.92s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
```

#### M4 — Pasted text(6).txt

```text
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 48 filtered out; finished in 0.60s
test result: ok. 56 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.81s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.63s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s
```

### B.10 Full workspace summary at Patch 3

Source: `Pasted text (2).txt`.

This was a complete workspace test, after the successful clean-directory executable proof. The following aggregate is calculated from all `test result: ok.` lines, including targets with zero tests.

- Passed test executions: 276
- Failed test executions: 0
- Test-result summaries: 46

Do not confuse these older workspace results with the current M4 targeted totals.

---

## Appendix C — Supplementary M5 mathematical check performed during handoff preparation

This appendix records a small independent check of the new capacity deduction in Section 16. No Rust source in the user's project was modified.

An independent arithmetic calculation formed the exact integer hue boundaries `ceil(k*Q/1530)` for all 1530 ranks, then examined their residues modulo `Q/P` for every supported P.

It also constructed translated boundary unions for representative consecutive-prefix lengths 1, 2, 3, 8, min(P,32), and min(P,64), removing duplicate requested lengths.

For P<=16 it enumerated the actual rank vectors at every boundary and compared each with the immediately preceding seed.

The results were:

```text
period residue cases: 13
translated boundary-set cases: 69
small-period distinct-vector cases: 22
discrepancies: 0
predicted full fixed-v1 seed-family sequence count: 12240
predicted full shifted seed-family sequence count: 3133440
```

The independent check used JavaScript arithmetic in the preparation environment, with exact integer products within the safe integer domain. It was not a Rust core implementation or a production benchmark. The full shifted vector family was not enumerated; its count follows from the boundary-class formula and the checked residue structure.

The next session should still implement and verify the theorem against the real `ClosedForm` and `seed_interval` functions, including wrapping, index equivalence, actual clock limits and both landing orientations.

The following compact reference procedure specifies the independent check for reproduction in Rust or another exact-integer verifier:

```text
for each P in {1,2,4,...,4096}:
    g = Q/P
    b = [ceil(k*Q/1530) for k in 0..1529]
    count distinct b mod g
    expected = 1530 if P=1 else 765
    assert count equals expected
    for each selected prefix length m:
        offsets = [(Q/4+5*n*g) mod Q for n in 1..m]
        union = all (boundary-offset) mod Q
        count distinct union entries
        expected = 1530 if P=1 else 1530*min(m,P/2)
        assert count equals expected
        if P<=16:
            for each union boundary seed:
                rank vector = floor(1530*((seed+offset) mod Q)/Q)
                verify preceding seed gives a different vector
                insert rank vector into a set
            assert set size equals expected
```

Here 5 is odd and permutes the P-point lattice. The independent check does not cover every possible odd step multiplier or arbitrary index selection; the general deduction uses modular invertibility, and next-session tests should include such cases.

This addition is a research lead, not a completed M5 milestone.

---

## Appendix D — Expected current math module exports

This is the M4 export surface supplied in the session. Check the live file before replacing it. The user has already applied and tested M4; no replacement is requested now.

**Path:** `crates/k8dnz-core/src/vision/math/mod.rs`

```rust
//! Exact mathematical analysis of the Cadence mechanism.

mod alignment;
mod closed_form;
mod inverse;
mod period;

pub use alignment::{alignment_for_recipe, solve_alignment, Alignment};
pub use closed_form::ClosedForm;
pub use inverse::{
    inverse_emissions, pair_for_rank, rank_for_pair, seed_interval,
    EmissionMatches, SeedInterval, UPPER_PAIR_ALPHABET,
};
pub use period::{
    analyze_period, sampled_hue_period, PeriodReport, FIELD_PERIOD_TICKS,
};
```

M5 should add only the necessary capacity module declaration and re-exports.

The parent `vision/mod.rs` should retain the original exports and `pub mod math;`.

Do not use the archived pre-M1 parent module in Appendix A as a replacement.

---

## End of carryover

The immediate next action is a small, verified M5 joint seed interval solver, followed by exact sequence-capacity accounting.

The accepted reconstruction and M1–M4 must remain intact.

The final goal remains an evidence-driven investigation of whether Cadence can represent existing information compactly, rather than a claim that compression has already been achieved.


### END NOTES 
