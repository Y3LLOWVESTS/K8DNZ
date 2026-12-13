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

### BEGIN NOTES - DECEMBER 13 2026 - 13:15 CST

# K8DNZ / The Cadence Algorithm — comprehensive carryover through M7a

**Session close:** December 13, 2026 (Central time)

**Current implementation:** Rust, fixed-frustum reference model `fixed-v1`

**Latest published checkpoint reported by Stevan:** `c984b5a` on `main`, pushed successfully December 12, 2026.

**Latest local verification:** M7a, 358 passing workspace test executions, zero failures, one intentionally ignored release benchmark.

**Next task:** M7b — mathematical design and falsification of richer symmetric/antisymmetric surface-wave families, before changing production behavior.

**Purpose:** Self-contained engineering handoff for the next session. Preserve original vision, accepted computational interpretation, exact mathematics, source contracts, completed work, measured results, negative results, limitations and next decisions. The actual repository is still the authoritative code source.

**Read this document before applying patches.** The earlier December 12 handoff is retained in selected archival sections below, but its next-action instructions and pre-M5 status are superseded by this document.

---

## Navigation

| Part | Contents |
|---|---|
| I | Current status, source authority, workflow, repository map, restart prompt |
| II | Exact reference geometry, timing, field, output vectors and M1–M4 summary |
| III | M5a–M5d joint inversion, capacity, timing representation, sequence rank/unrank, descriptors |
| IV | M6 release results, benchmark methodology, regression fix, published checkpoint |
| V | M7a proofs, characterization tests, repair and latest passing workspace |
| VI | Scientific claims, compression results, historical distinction, information limits |
| VII | Proposed M7b mathematical candidates, proof obligations and test plan |
| VIII | Future research roadmap, evidence preservation, restart commands, acceptance templates |
| IX | Archived detailed M1–M4 mathematical and API reference |
| X | Selected actual terminal output and test inventory |
| XI | Source fingerprints, preparation limitations and final session record |

For the next implementation session, read Parts I, V, VII and VIII first. Consult the other parts for the relevant mathematical or API contract.

---

# Part I — Current state and resumption instructions

## 01. Executive status

K8DNZ is a deterministic, modular codec research project inspired by a personal geometric vision described by Stevan.

The new implementation is deliberately separate from the older Cadence engine and its ARK, Merkle, ApexTrace, lane, timeexp and timemap experiments.

We returned to the geometry and timing instead of trying to optimize the previous compression artifacts.

The user accepted the numerical reconstruction as a useful working interpretation and elected to advance into mathematical research.

The geometry and event law have been made exact.

The reference generator has a closed form and a tractable inverse.

The existing reference field is now mathematically understood, including its full surface alphabet, quantization, phase/time/seed equivalence and antipodal symmetries.

The fixed-v1 generator can reconstruct its own structured outputs exactly from small standalone descriptors.

There is also an exact reversible arbitrary-byte representation, but its current stored form expands input rather than compressing it.

No result yet establishes competitive independent-file compression with the reconstructed mechanism.

The next phase investigates the color field, not the orbital mechanics or legacy compression infrastructure.

The key research question is whether additional genuinely independent structure in one shared surface field can enlarge the reachable sequence families while preserving tractable inversion and affordable description costs.

## 02. Immediate state at session close

| Item | Status |
|---|---|
| P1–P3 | Implemented, accepted and verified |
| P4 renderer | Deferred by user; not implemented |
| M1 exact contact | Verified |
| M2 closed form | Verified |
| M3 periods | Verified |
| M4 individual inverse | Verified |
| M5a joint inverse/capacity | Verified |
| M5b timing representation | Verified |
| M5c sequence rank/unrank | Verified |
| M5d descriptor/CLI/ledger | Verified |
| M6a release benchmarks | Verified |
| M6a.1 doctest repair/full regression | Verified |
| M6b consolidated specification | Written and committed |
| M7a field characterization | Verified locally |
| M7b wave mathematics | Next, not implemented |
| M7c experimental field | Future, not implemented |
| M7d exact alphabet | Future |
| M7e sequence capacity and period | Future |
| M7f inverse | Future |
| M7g comparison | Future |

There is no known blocking test failure at the latest local checkpoint.

The documentation status line in `docs/vision-field-m7a.md` still read `Status: Mathematical specification; regression pending` before the final workspace run.

Update that line after preserving the evidence if it has not already been changed.

The final M7a evidence directory exists in the reported terminal session; persistence under `/tmp` is not guaranteed after a reboot or cleanup.

M7a files were created after the reported `c984b5a` commit. No subsequent commit or push is established by the supplied messages.

Do not claim that M7a is published until the user confirms that fact.

Do not issue Git commands as part of the next patch unless the user specifically requests them; the user manages Git manually.

## 03. Latest evidence at a glance

| Measurement | Verified result |
|---|---:|
| Full workspace passed after M6a.1 | 352 |
| Full workspace passed after M7a | 358 |
| Full workspace failed after M7a | 0 |
| Full workspace ignored after M7a | 1 |
| M7a isolated tests | 6/6 |
| M7a isolated test runtime | 1.24 s |
| M7a suite runtime inside full workspace | 0.62 s |
| M7a surface brightness levels | 128 |
| M7a surface pairs | 147,072 |
| M7a distinct boundaries | 147,072 |
| M7a boundary probes | 441,216 |
| M7a temporal coverage samples | 524,288 |
| M7a coordinate equivalences | 73,728 |
| M7a symmetry test states | 3,840 |
| M7a height-alias pairs | 768 |
| Top-rim native pair alphabet | 1,530 |
| Fixed-v1 native full sequence family | 12,240 |
| Shifted diagnostic full sequence family | 3,133,440 |
| Fixed native descriptor, 4,096 pairs | 15 bytes |
| Shifted native descriptor, 4,096 pairs | 16 bytes |
| Timing descriptor, arbitrary 4,096 bytes | 6,156 bytes |
| New external dependencies in reconstruction | None reported |

The test count is the sum of Cargo test executions across targets, not a count of independent mathematical theorems or unique test functions.

The one ignored test is `vision_m6_benchmark`, intentionally run separately in release mode.

The earlier standalone benchmark did run and pass; its ignored status in the ordinary workspace does not mean it failed.

## 04. Source authority and provenance

Use the following priority order:

1. The user's most recent explicit description or correction to the vision.
2. The user's current project constraints and decisions.
3. The actual current local source tree and terminal output.
4. The December 11 updated fixed-frustum build plan.
5. The verified reference mathematics and evidence records.
6. Earlier carryover notes as historical technical context.
7. Earlier README, BLUEPRINT, NOTES, NOTES2 and TODO2 as evidence about prior experiments, not current instructions.

The repository remains the source of truth; no assistant-provided code block is proof that the exact bytes were installed.

The latest source bundle supplied in this conversation is generated at `2026-12-13T03:44:31Z`, lists 251 files and predates M5–M7a.

The two available names `codebundle.md` and `codebundle(2).md` were byte-compared during this handoff and are identical.

They include M1–M4 but not `capacity.rs`, `representation.rs`, `sequence.rs`, `descriptor.rs`, `vision_repr.rs`, `vision_bench.rs` or the M7a integration suite.

Those later implementations are supported by the supplied patch history, compiler/test logs, commit listing, and known interfaces. Their exact current source text must be checked against a fresh bundle.

Do not reconstruct or overwrite the new files from this old bundle.

Do not assume the M6b documentation content has been freshly read from the local checkout; the user reported its saved hash and successful commit.

The current notes contain new mathematical proposals for M7b, explicitly marked proposed; they do not assert any M7b implementation or test pass.

### Primary source inventory

| Source | Role |
|---|---|
| `VISUAL.jpeg` | Original spatial reference, combines moments |
| `UPDATED_BUILDPLAN.MD` / `(2)` | December 11 fixed-frustum plan |
| `Pasted text(7).txt` | Previous comprehensive carryover through M4 |
| `codebundle.md` / `(2)` | Last source snapshot supplied here, post-M4 |
| `Pasted text(8).txt` | M5a terminal evidence |
| `Pasted text(9).txt` | M5b terminal evidence |
| `Pasted text(10).txt` | M5c terminal evidence |
| `Pasted text(20261213-043446).txt` | M5d terminal evidence |
| `Pasted text(20261213-045247).txt` | M6a terminal evidence, including initial doctest failure |
| `Pasted text(20261213-045801).txt` | M6a.1 corrected workspace evidence |
| User's commit and push transcript | `c984b5a`, M6b preservation |
| User's M7a isolated transcript | Successful repair and six tests |
| `Pasted text(20261213-184043).txt` | Latest full workspace regression, 358 pass |
| `README.md` | Historical law-program claims |
| `BLUEPRINT.MD` | Historical Genesis goal and compression doctrine |
| `NOTES.MD` / `NOTES2.MD` / `TODO2.MD` | Historical design and time experiments |

The supplied M6a source and evidence are not a cross-platform replication.

Do not use internet search to replace private source files or user-provided evidence.

## 05. User workflow and non-negotiable engineering rules

- Repository root: `/Users/mymac/Desktop/K8DNZ`.
- Development environment: local macOS Terminal and VS Code.
- Use Rust for implementation.
- No Python for this project.
- Use Bash for terminal scripts; no comments in Bash blocks intended to be pasted into Terminal.
- Make small, reviewable patches.
- State whether a path is new or an existing file being modified.
- Prefer complete paste-ready file contents for source changes.
- Distinguish shell commands from file contents unmistakably.
- Use a fail-fast subshell or a Bash heredoc, not `set -e` in the interactive Zsh parent.
- No Git/GitHub commands unless the user requests them.
- Never delete or overwrite existing work without clear justification and a safe backup.
- Never reset golden outputs to hide regressions.
- Unset `UPDATE_GOLDENS` when running verification.
- Format only changed/new source files, not the whole legacy workspace by default.
- Preserve existing public APIs and legacy data formats.
- Do not add new dependencies for simple exact arithmetic.
- Do not pull a target corpus into the generator or decoder.
- No floats, radians, pi, wall-clock time or platform-dependent color conversion in core logic.
- Visualization may use configurable pi/tau; it must not feed back into core results.
- Use modular arithmetic for angular wrap; use checked arithmetic for clock and size overflow.
- Preserve exact position continuity at transfer.
- Preserve opposite sides and shared height through the climb.
- Do not introduce per-dot fields masquerading as a shared frustum.
- Do not authorize extra emissions merely to obtain a larger alphabet.
- Do not treat native procedural data compression as independent-file compression.
- Record actual output sizes, all descriptor costs, and exact reconstruction hashes.
- Report failed or negative experiments.

### Installation convention learned from M7a

When supplying a `cat > path <<'EOF'` command, explicitly tell the user that the entire block belongs in Terminal.

If supplying only Rust source, explicitly tell the user to paste that source into the named `.rs` file.

Do not mix the two workflows ambiguously.

A literal `cd /Users/...` or `cat > ... <<'EOF'` in a Rust source file is not a Rust syntax defect in the intended implementation; it indicates that a wrapper was pasted into the wrong location.

The M7a failure was exactly this situation and was repaired without changing the math.

## 06. Suggested prompt for the next session

> Resume K8DNZ from `K8DNZ_CARRYOVER_2026-12-13.md`, the latest codebundle and the updated fixed-frustum build plan. P1–P3 and M1–M7a are verified, 358 workspace test executions pass with zero failures and one intentionally ignored benchmark. The last reported published commit is `c984b5a`; M7a is locally verified and may still need evidence preservation and a manual commit. Preserve fixed-v1, its motion, color field, golden bytes, descriptors and all legacy work. Do not use Python or issue Git commands unless explicitly requested. Begin M7b by developing and falsifying the mathematics of more expressive shared-surface symmetric/antisymmetric waves, not by resuming ARK, ApexTrace, timeexp or compression optimization. Review the fresh source before proposing a patch; no new model is yet selected or implemented. Use exact fixed-point integer turns, complete paste-ready files, comment-free Bash, independent oracle tests and honest accounting. Distinguish verified results from mathematical deductions and candidate designs. Do not imply that arbitrary-file compression has been achieved. The dedicated renderer remains deferred.

## 07. Current repository map

The following map is reconstructed from the pre-M5 bundle plus the later successful commit listing and M7a test output.

It is a navigation map, not a byte-for-byte source manifest.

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
            capacity.rs
            representation.rs
            sequence.rs
            descriptor.rs
      tests/
        vision_cycle.rs
        vision_bench.rs
        vision_field_characterization.rs
        cadence_ticks_stable.rs
        golden_stream.rs
    k8dnz-cli/
      src/bin/
        vision.rs
        vision_repr.rs
      tests/
        vision_cli.rs
    k8dnz-apextrace/
      ... legacy preserved ...
  docs/
    UPDATED_BUILDPLAN.MD
    vision-v1.md
    vision-math-v1.md
    vision-field-m7a.md
    vision-evidence-v1/
      environment.txt
      benchmark.txt
      workspace-tests.txt
  scripts/
    make_codebundle.sh
```

### Ownership of the new modules

| Module | Responsibility |
|---|---|
| recipe | Immutable reference parameters and validation |
| dynamics | Sequential state machine, timing, gate, handoff, climb, reset |
| field | Pure deterministic RGB sampler |
| emission | Sample both positions at a valid landing, A before C |
| alignment | Linear congruence solver and simultaneous contact |
| closed_form | Direct state/event queries without stepping |
| period | Sampled recurrence and multiplicity reports |
| inverse | Rank/pair conversion and individual inverse |
| capacity | Exact joint seed sets and counts |
| representation | Byte/rank mapping, canonical timing addresses, K8T1 |
| sequence | Canonical rank/unrank of native sequence families |
| descriptor | K8S1/K8T1 framing, exact ledger and bounded decode |
| vision binary | Simulation and inspectable trace |
| vision_repr binary | Standalone descriptor encode/decode/inspect |
| vision_bench | Explicit release benchmark, independent comparisons |
| vision_field_characterization | M7a field mathematics boundary and coverage checks |

Keep the baseline `vision::field::color_at` and `VisionMachine` behavior stable.

A future experimental field should be separately identifiable and not silently alter the existing serialized meaning of recipe IDs 0 and 1.

The best architecture for M7c is not yet committed; decide after M7b mathematics and a fresh source review.

---

# Part II — Mathematical baseline (current consolidated summary)

## 08. Notation and model choices

| Symbol | Definition |
|---|---|
| Q | 2^32 = 4,294,967,296 raw units per turn |
| H | Q/2 = 2,147,483,648 |
| U | Q/256 = 16,777,216 |
| r | Lower radius = 128 |
| R | Upper radius = 256 |
| Z | Frustum height = 640 |
| N | Climb steps = 128 |
| j | Completed climb steps, 0 through N |
| p | Local surface phase, u32 |
| t | Absolute tick, checked u64 |
| s | Initial hue seed, u32 |
| T | Mechanical cycle length in ticks, if emitting |
| P | Sampled hue period in emissions |
| K | Upper pair alphabet = 1,530 |
| W | 5Q/4096 = 5,242,880 raw hue units/tick |
| g | Q/P, sampled lattice step magnitude |

The actual angle domain is the ring Z/QZ, not floating-point radians.

The geometry is fixed in space; the apparent increase in radius during ascent results from the fixed larger cross-sections at higher j.

Use `u128` for wide intermediate products when required.

The numerical choices r, R, Z, rates, starting phases, exact contact, reset and field formula are provisional engineering choices accepted for the reference model, not independently measured physical facts from the original account.

The new mechanics distinguish equality of local angular phases from simultaneous world-space contact.

### Free orbit

A(n) = A0 + n*vA mod Q.

C(n) = C0 - n*vC mod Q.

Reference A0=H, C0=0, vA=5U, vC=7U.

Reference lower gate is A=0 and C=H at the same positive tick.

Each congruence requires n=128 modulo 256.

At n=32 and n=96 the local phases agree but both contacts are false.

At n=0 the dots are outward; neither is at the appropriate transfer point.

At n=128 the correct contacts hold.

### Transfer

Centers of A,B,C on x-axis: -2r, 0, +2r.

A's right edge and B's left edge are the same position x=-r.

C's left edge and B's right edge are the same position x=+r.

Transfer A=0 on its original ring into L=H on B.

Transfer C=H on its original ring into L+H=0 on B.

The changed angle origin is not a physical teleportation.

There is no additional time tick for transfer.

Velocity changes are instantaneous in this model; no force or acceleration law has been inferred.

### Lockstep

L(j)=H+j*vL mod Q.

C phase=L(j)+H mod Q.

Reference vL=3U, N=128.

Both advance in tandem for 1.5 turns and reach upper rim L=0, C=H.

Exact section radius numerator = r*(N-j)+R*j.

Exact height numerator = Z*j.

Common denominator = N.

For reference, radius=128+j, height=5j.

At j=N authorize only L=0 or L=H.

Equivalent condition: N*vL=0 modulo H.

An invalid landing terminates the attempt without output; no extra in-place rotation rescues it.

### Cycle and reset

At a successful landing, capture terminal tick, both phases and both colors before resetting.

A is always the first sample, including swapped spatial orientation.

No extra tick for the emission or reset.

Next cycle starts with original free phases, global clock and seed preserved.

Fixed T=128+128=256 ticks.

The shifted diagnostic initializes A0=H+vA and C0=0-vC, so first contact is at 127 and T=255.

The shifted diagnostic still samples the same field and lands on the same upper diameter.

Changing only A's initial phase in that direction makes the exact contacts incompatible.

### Independent field formula

D(j,N)=floor(Q*j/(4*N)).

B(j,N)=128+floor(127*j/N).

h=(p+D(j,N)+W*(t mod4096)+s) mod Q.

b=B(j,N).

sector=floor(6h/Q).

fraction=6h mod Q.

up=floor(b*fraction/Q).

down=b-up.

| Sector | RGB |
|---|---|
| 0 | b,up,0 |
| 1 | down,b,0 |
| 2 | 0,b,up |
| 3 | 0,down,b |
| 4 | up,0,b |
| 5 | b,0,down |

Reject N=0 or j>N.

Color depends on current position and time, not on accumulated travel or dot identity.

Sampling both locations on this one field is essential.

Antipodal points share brightness and differ in hue by H.

For every channel, A+C=b.

At top b=255, the second color is determined by the first.

### Reference output examples

| Emission | Tick | A | C |
|---|---:|---|---|
| 1 | 256 | 00 A0 FF | FF 5F 00 |
| 2 | 512 | FF 00 C0 | 00 FF 3F |
| 3 | 768 | E0 FF 00 | 1F 00 FF |
| 4 | 1024 | 00 FF FF | FF 00 00 |
| 17 | 4352 | 00 A0 FF | FF 5F 00 |

Seed zero and seed 42 are in the same fixed-v1 16-pair equivalence cell.

The 96-byte 16-pair reference hash is:

```text
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
```

The shifted seed-zero first pair at tick 255 is `00 A2 FF FF 5D 00`.

A seed shifted by H swaps A/C colors without changing the trajectory.

The same seed and recipe always reproduce the same output, subject to the checked clock domain.

## 09. M1–M4 mathematical bridge

M1 solves simultaneous contact by two linear congruences.

For `a*n=b mod Q`, let d=gcd(a,Q).

No solution exists unless d divides b.

Divide a,b,Q by d; the reduced coefficient is invertible modulo Q/d.

Solve for the residue using the modular inverse.

The two moduli are powers of two.

Their congruences are compatible precisely when residues agree modulo the smaller modulus.

If compatible, use the larger modulus and its residue; zero residue means the first positive solution is that modulus, not tick zero.

M2 computes direct records and emission ticks, using checked multiplication of cycle length and one-based index.

The sequential machine is retained as an independent motion oracle.

A valid recipe can be non-emitting: unreachable contact and an invalid rim landing are different cases.

M3 gives `P=4096/gcd(4096,T)` for sampled hue.

For fixed-v1 P=16; for shifted P=4096.

Each per-seed fixed sequence has 16 distinct pairs; shifted visits all 1,530 ranks with multiplicity 2 or 3.

For supported power-of-two P>1, moving P/2 emission positions shifts hue by H and swaps the ordered pair.

Distinguish recurrence of the hue from recurrence of quantized samples; the code checks RGB period and collisions.

M4 characterizes a canonical upper-rim rank:

`k=floor(K*h/Q)` where K=1530.

The rank interval is `[ceil(kQ/K),ceil((k+1)Q/K))`.

Each rank interval is nonempty and has width 2,807,168 or 2,807,169 raw hues.

There is a bijection between ranks 0..1529 and valid ordered complementary upper-rim RGB pairs.

Invalid color pairs cannot be represented by this field and must not be silently projected to nearest ranks.

At one known emission index, the inverse seed set is the rank interval shifted by the negative of that index's base hue.

The shifted interval may wrap across zero; its raw length remains unchanged.

At a known seed, solve for the emission indices whose sampled lattice points lie in the interval, using modular arithmetic.

M4 returns all matches in one period; repeat by adding periods, subject to absolute clock limits.

Further details, reference vectors, exact public contracts and early verification are in Part IX (archived M4 reference).

---

# Part III — M5 completed mathematical and codec work

## 10. M5a: joint inversion and exact sequence capacity

### Question

For a fixed recipe, is there a single seed that explains an entire set of observed emission pairs?

This is stronger than finding a different seed for each color.

### Exact joint inversion

For each observation (one-based index i, ordered pair y), compute the individual inverse seed interval.

Start with the full raw seed domain `[0,Q)` for an emitting recipe.

Convert a wrapping modular interval to one or two ordinary half-open linear spans.

Intersect those spans with the accumulated feasible set.

An invalid pair clears the feasible set.

Even after the set becomes empty, continue validating later indices so a clock-overflow error is not suppressed by an earlier impossible target.

The final set is empty or one circular arc, represented by at most two sorted linear spans.

The total count of compatible seeds is the sum of span lengths, not the count of grid probes.

The result can return a witness seed without enumerating all seeds.

### Why the intersection has this structure

Every individual color-rank seed interval is strictly shorter than H.

If a nonempty intersection exists, choose a point common to all constraints and unwrap around that point.

Each short interval has a unique connected representation through that point.

The common intersection in that representation is one interval.

The modular image is therefore connected, with at most two spans when split at raw seed zero.

This is a deduction from the interval law, not a universal theorem for arbitrary future fields.

### Exact family capacity

For a nonempty consecutive prefix of length m and sampled period P:

```text
B(m,P) = 1530 * min(m,max(1,P/2))
B(0,P) = 1
```

For an arbitrary finite selection of indices, replace the prefix count with the number of distinct index classes modulo `max(1,P/2)`.

The theorem applies to the fixed-v1 field with the supported power-of-two periods.

Do not automatically generalize it to experimental waves.

### Proof sketch

Let `b_k=ceil(kQ/K)` denote the boundary for rank k.

For emission i with base hue a_i, the seed-domain boundaries are `(b_k-a_i) mod Q`.

The ordered vector of colors changes at these boundaries.

Since K=1530 is even, translating the rank boundary set by H yields the same set.

The sampled hue offsets traverse a P-point uniform lattice.

For P>1, offsets i and i+P/2 translate by H and have the same boundary set.

Other offset classes yield disjoint sets of boundaries.

To see this, write `b_k=kQ/K+e_k` with 0<=e_k<1.

For a collision of translated boundaries, compare the unrounded difference with a lattice multiple g=Q/P.

The nonzero rational discrepancy is at least g/K, which is greater than one raw unit for P<=4096.

The difference of rounding errors has absolute value less than one.

Consequently a collision requires the unrounded difference itself to be a lattice multiple.

Since gcd(K,P)=2 for P>=2 (K has one factor of two), the only such classes are equality or a half-turn shift.

For P=1, there is one class.

Counting distinct translated boundaries gives the stated capacity.

Distinct cells produce distinct ordered observation vectors: the inverse set for each such vector is an intersection of short circular intervals and is connected if nonempty.

A vector cannot reappear in a separated cell with a different vector between them.

This proof avoids enumerating 2^32 seeds.

### Capacity table

| Prefix m | Fixed P=16 | Shifted P=4096 |
|---:|---:|---:|
| 0 | 1 | 1 |
| 1 | 1,530 | 1,530 |
| 2 | 3,060 | 3,060 |
| 3 | 4,590 | 4,590 |
| 4 | 6,120 | 6,120 |
| 5 | 7,650 | 7,650 |
| 6 | 9,180 | 9,180 |
| 7 | 10,710 | 10,710 |
| 8 | 12,240 | 12,240 |
| 16 | 12,240 | 24,480 |
| 128 | 12,240 | 195,840 |
| 1024 | 12,240 | 1,566,720 |
| 2048 | 12,240 | 3,133,440 |
| 4096 | 12,240 | 3,133,440 |

One rank has log2(1530) approximately 10.58 bits of selection capacity; it requires 11 bits in a fixed-width index.

The fixed sequence family saturates at 8 observations: 12,240 possibilities, about 13.58 bits, 14 fixed selector bits.

The shifted sequence family saturates at 2,048 observations: 3,133,440 possibilities, about 21.58 bits, 22 fixed selector bits.

These are distinct output families across all seeds, not serialized lengths or input entropy estimates.

A single seed has only 16 or 4,096 emissions per respective cycle of the sampled hue.

The complete family is far smaller than an unrestricted product of 1,530 possibilities per observation.

### Seed-42 control

Fixed-v1 seed 42, first 16 observed pairs, joint feasible seed span `[0,350897)`.

350,897 raw seeds generate the same observed fixed sequence.

This is not a failure of inversion; it is the exact ambiguity due to quantization.

Canonicalization removes this redundant choice rather than serializing a full seed.

The separate release benchmark uses seed `0x12345678`, which yielded a 350,896-seed fixed cell; this differs by one and is not a contradiction.

### Public API record

Path: `crates/k8dnz-core/src/vision/math/capacity.rs`.

Names below were supplied in the implemented M5a patch; verify exact visibility and method signatures in the updated bundle before editing.

- `SeedConstraint { pub index: NonZeroU64, pub pair: [u8; 6] }`.
- `SeedSpan { pub lo: u64, pub hi: u64 }`.
- `JointSeedReport` exposes `cycle_ticks`, `period`, and a private span vector.
- Report accessors: `spans`, `total_seeds`, `is_reachable`, `contains`, `witness_seed`.
- `joint_seed_intervals(recipe, constraints) -> Result<Option<JointSeedReport>, VisionError>`.
- `prefix_sequence_count(period: NonZeroU64, length: u64) -> Option<u64>`.
- `selected_sequence_count(period, indices: &[NonZeroU64]) -> Option<u64>`.
- `selection_bits(count: u64) -> Option<u32>`.

`None` for joint inversion indicates a non-emitting model; an emitting model with no matching seeds returns a report with empty spans.

Use exact integer bit count: zero possibilities is invalid, one requires zero selection bits, otherwise ceil(log2(count)).

A non-power-of-two or unsupported P>4096 is rejected by capacity helpers.

### Verification

M5a new isolated tests: 14 passed, zero failed.

Vision library targeted tests after patch: 70 passed, one unrelated test filtered.

Reference seed cell and boundary-oracle calculations matched.

The workspace and all later milestones also passed this module's tests.

## 11. M5b: reversible timing representation and its negative result

### Byte alphabet

Define byte b (0..255) as canonical upper pair rank b.

This is one chosen reversible mapping into the 1,530-rank alphabet, not a unique natural interpretation of RGB.

Ranks 256..1529 are not byte symbols in this mode.

Use shifted diagnostic recipe, fixed seed zero and P=4096.

For each byte, compute the earliest matching one-based emission index in one period using the inverse.

Store its zero-based address in [0,4095].

Decode by direct indexed sampling, recover rank, reject non-byte ranks.

All 256 bytes are reachable in this model.

In one complete period there are 686 addresses whose rank belongs to the byte subset; choose the earliest for canonical encoding.

The decoder accepts other valid addresses that yield the same byte; the encoder produces canonical ones.

The schedule is independent random access per byte, not a strictly increasing physical timeline.

Repeated addresses and addresses in decreasing order are valid in this representation.

Do not conflate this with the older first-future-hit SRTM experiment.

### K8T1 timing descriptor

The fixed recipe, seed, schedule mode and mapping are part of the decoder's shared format law.

Layout:

```text
0..4   ASCII K8T1
4..12  input byte count, unsigned u64 little endian
12..   12-bit addresses, packed high-first
```

Pack two addresses a,b as:

```text
byte0 = a >> 4
byte1 = ((a & 15) << 4) | (b >> 8)
byte2 = b & 255
```

For an odd number of addresses, the last low nibble is zero padding.

Reject nonzero padding, invalid header, invalid exact length, integer overflow and invalid decoded symbol.

Stored payload bytes = ceil(12*m/8).

Total bytes = 12 + ceil(12*m/8).

No checksum is stored.

Every nonempty input expands by at least 50% before header cost (and odd-address padding).

An empty input still requires the 12-byte header.

### Crucial negative result: consecutive shared-seed bytes

Could we avoid storing an address for each byte by asking one common seed to generate consecutive byte ranks?

For fixed and shifted recipe with this specific mapping, no ordered two-byte input is reachable in consecutive emissions using one shared seed.

Why: the rank arc 0..255 occupies only 256 of 1,530 ranks.

Between fixed landings the hue shift is 5/16 turns, about 478 rank positions.

Between shifted landings the shift is 1275/4096 turns, about 476 rank positions.

The corresponding circular displacement cannot fit within the byte arc; the wraparound alternative is even farther away.

The exact quantized displacement is one of the neighboring integers, and neither fits the 255-step span.

This rules out this mapping plus consecutive shared seed under these two recipes, not all possible data mappings or future field laws.

Exhaustive verification covered all 65,536 ordered two-byte messages for each of two recipes: 131,072 cases, zero reachable.

This is a useful falsification, not a reason to hide the result.

### Implemented interface

Path: `math/representation.rs` under vision.

Constants:

```text
TIMING_PERIOD = 4096
TIMING_CYCLE_TICKS = 255
TIMING_SEED = 0
TIMING_ADDRESS_BITS = 12
TIMING_HEADER_BYTES = 12
```

`RepresentationError` variants supplied in the patch:

- `Model(VisionError)`
- `ModelMismatch`
- `MissingAddress(u8)`
- `InvalidAddress(u16)`
- `NonBytePair`
- `InvalidHeader`
- `InvalidLength`
- `InvalidPadding`
- `LengthOverflow`

`TimingCodec` contains a direct model and a canonical `[u16;256]` address table.

Methods: `new`, `address_for_byte`, `pair_at_address`, `byte_at_address`, `encode`, `decode`.

Helpers: `byte_to_pair`, `pair_to_byte`, `timing_recipe`, `timing_payload_bytes`, `timing_encoded_bytes`, `fit_shared_seed_bytes`.

`fit_shared_seed_bytes(recipe,input)` returns a joint report or model error rather than pretending every input is reachable.

### Verification and limits

Eight isolated tests passed in 0.56 s.

78 vision library tests then passed.

All 65,536 two-byte messages round-tripped through the timing codec.

131,072 shared-seed consecutive-byte cases had zero reachable sequences.

This proves lossless representability, not compression.

No data-independent argument can make the stored 12-bit addresses smaller than the original bytes without exploiting additional structure or an alternative encoding.

## 12. M5c: canonical sequence selector

### Problem

A seed is not a unique output identifier.

Millions of different raw seeds can share a quantization cell for a single emission.

Many seeds still share a cell for a complete periodic sequence.

We want a compact bijective index over the distinct output sequences of a given recipe and length.

### Index construction

For m>0 use the first min(m,max(1,P/2)) representative indices.

For each representative compute its rank-zero inverse seed interval start.

The negative of this start is the base hue shift for its translated boundary set.

Store only these u32 bases.

Do not allocate all 3,133,440 boundaries in production.

Each base describes 1,530 boundaries analytically.

The maximum logical base storage is 2,048*4=8,192 bytes.

For fixed-v1 m>=8, the base vector uses 8*4=32 logical bytes.

The benchmark reported 96 inline bytes for the index struct on the tested architecture, separate from base vector heap storage.

Do not interpret these logical numbers as precise allocator or cross-platform memory measurements.

### Counting boundaries

For x in [0,Q], the unshifted number of boundaries strictly below x is:

```text
C(x)=0 if x=0
C(x)=1+floor(K*(x-1)/Q) otherwise
```

This follows from `ceil(kQ/K)<x` iff `kQ/K<=x-1`.

For a translated boundary set, count the boundaries in the circular interval from base through base+seed inclusive.

Split the interval at Q if necessary.

Sum the translated counts for all representative bases.

The result counts boundaries at or below the raw seed in sorted seed order.

### Rank and unrank

If m=0 there is exactly one sequence, selector zero and canonical seed zero.

Otherwise if cumulative count is positive, rank=count-1.

If count is zero, the seed is in the wrapped final cell, rank=B-1.

Unrank r by binary search for the smallest seed whose cumulative count exceeds r.

There are at most 32 decisions across the raw u32 domain.

That boundary is the canonical representative of the cell.

A canonical seed need not be the numerically smallest member of a wrapping interval: the choice is the cell's starting boundary, consistently ordered by boundaries.

Recovering a selector from target pairs uses joint seed inversion, then ranks a witness seed.

Out-of-range selectors and unreachable sequences are not accepted.

The exact sequence length participates in the model; count multiplication must fit the supported clock domain.

### Independent boundary-oracle controls

| Recipe/length | Boundaries | First | Last | Seed42 rank | Seed42 canonical |
|---|---:|---:|---:|---:|---:|
| Fixed m=1 | 1,530 | 1,052,689 | 4,293,212,816 | 1,529 | 4,293,212,816 |
| Fixed m=8 | 12,240 | 0 | 4,294,616,400 | 0 | 0 |
| Shifted m=2048 | 3,133,440 | 0 | 4,294,965,926 | 0 | 0 |

An earlier independent integer JavaScript calculation formed and sorted the complete boundary arrays; no Python was used.

The production code uses analytical counting, not this large oracle array.

### Interface record

Path `math/sequence.rs`.

`SequenceError`: `Model(VisionError)`, `ModelMismatch`, `OutputTooLarge`.

`SequenceIndex` owns recipe, length, cycle_ticks, period, sequence_count and a vector of u32 bases.

Important methods (check live signatures):

```text
new(recipe,length)
length()
cycle_ticks()
period()
sequence_count()
boundary_class_count()
selector_bits()
boundary_count_at_or_below(seed)
rank_for_seed(seed)
seed_for_rank(selector)
canonical_seed(seed)
rank_for_pairs(pairs)
model_for_rank(selector)
decode_prefix(selector)
```

`new` returns `Result<Option<Self>,SequenceError>`; no emitting model => None.

`rank_for_pairs` returns `Result<Option<u64>,SequenceError>`; unreachable => None.

`seed_for_rank` returns `Option<u32>`; selector outside family => None.

The other model/decode methods respect these errors and optional values.

### Verification

Nine isolated tests passed.

87 vision library tests passed.

Canonicalization verified for all 13 sampled power-of-two periods.

All 12,240 fixed sequence selectors round-tripped.

The shifted oracle enumerated 3,133,440 distinct boundaries, with 266 selector checks.

Do not say that every shifted selector was independently fully decoded; the exact boundary set and sampled rank/unrank checks plus proof are the evidence.

The largest index build remains bounded to 2,048 stored bases.

## 13. M5d: standalone descriptors and byte ledger

### Purpose

Move from in-memory proofs to actual file encode/decode and exact accounting.

Ensure decoding works without the original input file present in the decoder's working directory.

Do not use the historical ARK formats for the new proof.

Two descriptor formats are recognized by the new CLI.

K8T1 is the timing format already described.

K8S1 stores a canonical native sequence selector.

### K8S1 binary layout

```text
0..4    ASCII K8S1
4       recipe ID: 0 fixed, 1 shifted
5..13   number of RGB pairs, u64 little endian
13..    canonical selector, little endian, ceil(selector_bits/8) bytes
```

The source is interpreted as ordered six-byte RGB pairs; an invalid input length is rejected.

The exact allowed selector width is derived from recipe period and count.

Unused high bits of the selector payload are zero.

The selector must be in range.

Count and clock multiplication are checked.

The count is part of the descriptor, so very long periodic sources cannot be reconstructed from selector alone without a length.

Header size is 13 bytes.

Empty sequences need no selector payload, thus 13 bytes.

Fixed m>=8 uses 14 selection bits plus 2 padding bits, total 15 bytes.

Shifted m>=2048 uses 22 selection bits plus 2 padding bits, total 16 bytes.

At one pair, 11 selector bits require two bytes, thus 15 bytes for either recipe.

The header overhead is not optimized yet; this was a clarity and verification milestone.

No checksum, explicit seed, residual or target corpus is embedded in these descriptors.

The shared recipe law, field, mapping and decoder must be available to both sides.

They are not universal standalone executable programs.

### Exact byte ledger

The ledger separates:

- format identifier bits
- recipe identifier bits
- count bits
- selection bits
- padding bits
- recipe parameter bits (zero for these named built-ins)
- explicit seed bits (zero)
- start position bits (zero)
- mapping parameter bits (zero)
- schedule mode parameter bits (zero)
- block table bits (zero)
- residual bits (zero)
- checksum bits (zero)

A zero in a category means that category is fixed by the versioned shared model or absent, not that the associated information is magically unnecessary.

For fixed 16 pairs: 32+8+64+14+2=120 bits.

For shifted 4,096 pairs: 32+8+64+22+2=128 bits.

For timing seven bytes: 32+64+84+4=184 bits.

For timing 4,096 bytes: 32+64+49152=49248 bits.

`accounted_bits` must equal `actual_bits` and `unaccounted_bits` must be zero.

Output bytes and output bits are reported separately from stored descriptor bits.

`shared_model_required=true` is explicitly printed.

### CLI contract

Binary: `vision_repr`.

```bash
cargo build -p k8dnz-cli --bin vision_repr
cargo build --release -p k8dnz-cli --bin vision_repr
target/release/vision_repr encode-timing INPUT OUTPUT
target/release/vision_repr encode-sequence fixed INPUT OUTPUT
target/release/vision_repr encode-sequence shifted INPUT OUTPUT
target/release/vision_repr decode DESCRIPTOR OUTPUT MAX_OUTPUT_BYTES
target/release/vision_repr inspect DESCRIPTOR
```

Use actual filenames and an explicit numeric output limit when invoking.

The CLI uses create-new output semantics so an existing output file is not overwritten.

It reads the whole input/descriptor into memory; streaming is a possible future improvement, not implemented here.

A failed write can leave a partial output file; atomic temporary-file rename is not established.

Decoder checks maximum reconstructed bytes before allocation.

Malformed descriptors, lengths, padding, selectors, non-byte addresses and excessive output sizes are rejected.

The inspect path validates framing and ledger; it does not establish that every timing address maps to a byte. Semantic validation happens in decode.

### Interface record

Path `math/descriptor.rs`.

`RecipeId { FixedV1, ShiftedV1 }`, methods `to_byte`, `from_byte`, `recipe`.

`DescriptorMode { Timing, Sequence(RecipeId) }`.

`DescriptorError` variants supplied:

```text
Representation(RepresentationError)
Sequence(SequenceError)
InvalidHeader
InvalidRecipe
InvalidLength
InvalidPadding
InvalidSelector
UnreachableSequence
LengthOverflow
OutputLimitExceeded
AllocationFailed
ModelMismatch
```

`BitLedger` fields include mode, item_count, output_bytes, format_bits, recipe_id_bits, count_bits, selection_bits, padding_bits.

Methods include total_bits, total_bytes, output_bits.

```text
inspect_descriptor(bytes: &[u8]) -> Result<BitLedger, DescriptorError>
encode_timing(input: &[u8]) -> Result<Vec<u8>, DescriptorError>
encode_sequence(recipe: RecipeId, input: &[u8]) -> Result<Vec<u8>, DescriptorError>
decode_descriptor(bytes: &[u8], max_output_bytes: u64) -> Result<Vec<u8>, DescriptorError>
```

### Actual standalone proof

Proof directory: `/tmp/k8dnz-m5d.yP8MrD`.

The encoder and decoder ran in separate temporary directories and with a clean explicit environment.

The input source remained in the encoder directory; the decoder was supplied its binary, descriptor and output limit.

The equality/hash comparison was done outside the decoder.

This is practical standalone evidence, not OS-enforced sandbox isolation or a proof that no filesystem read was possible at all.

Fixed RGB input 96 bytes => K8S1 15 bytes => 96 bytes, exact.

Seven-byte binary `K8DNZ\0\xff` => K8T1 23 bytes => 7 bytes, exact.

Debug and release encoder outputs matched.

The expected too-small-output-limit failure was printed as `vision_repr: OutputLimitExceeded`.

No false success was reported for that deliberately failing command.

Fixed descriptor hex:

```text
4b 38 53 31 00 10 00 00 00 00 00 00 00 00 00
```

Binary timing descriptor hex:

```text
4b 38 54 31 07 00 00 00 00 00 00 00 20 a2 47 27 40 08 03 50 65 44 30
```

RGB source and reconstruction SHA-256:

```text
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
```

Seven-byte source and reconstruction SHA-256:

```text
07d33db9f36409c99e3e4c048b39cedccd016fa3bdaaf952b030635a89649967
```

### Verification totals

Eight isolated descriptor tests passed.

95 targeted vision library tests passed.

Eight vision cycle integration tests passed.

Two vision binary unit tests passed.

Nine vision CLI integration tests passed.

Three selected legacy cadence/golden tests passed.

117 targeted test executions in the combined suite; 125 including the repeated isolated eight.

Debug and release builds succeeded.

The native descriptors encode reachable native sequences only; invalid complementary relationships and incompatible sequences are rejected.

---

# Part IV — M6 evidence and published checkpoint

## 14. Benchmark methodology and release verification

M6a added `crates/k8dnz-core/tests/vision_bench.rs`.

The benchmark is intentionally ignored in default test runs.

Use `cargo test --release -p k8dnz-core --test vision_bench -- --ignored --nocapture --test-threads=1` for explicit measurement.

The test requires release mode.

It uses a warm-up plus five repetitions, with median timing and min/max reporting.

`Instant` is for measurement only, not simulation.

`black_box` discourages optimization away of the workload.

Assertions check exact equality of output; no timing threshold is an acceptance assertion.

Benchmark seed: decimal 305419896 = hex 0x12345678.

Fixed and shifted recipes are both exercised.

Generation uses 10,000 emissions in each case.

Distant query workload uses 4,096 indices beginning at one billion with stride 1,000,003.

Individual inverse comparison uses 128 target pairs and uncached scans over one period.

Joint inverse comparison uses 4,100 grid seeds and 8 or 16 constraints.

Canonical rank/unrank compares exact selector roundtrips.

Descriptor tests compare byte equality and exact bit ledgers.

Benchmark system recorded:

```text
rustc 1.96.1 (31fca3adb 2026-06-26)
cargo 1.96.1 (356927216 2026-06-26)
Darwin x86_64
Intel(R) Core(TM) i5-8257U CPU @ 1.40GHz
8589934592 bytes RAM
```

These are reported system/toolchain values, not assumed current in every next session.

### Release regression before benchmark

95 vision library tests passed in release.

8 core vision integration tests passed.

2 vision binary unit tests passed.

9 CLI integration tests passed.

114 targeted release test executions, zero failures.

### Generation performance

| Recipe | Emissions | Ticks stepped | State machine median ns | Direct median ns | Speedup |
|---|---:|---:|---:|---:|---:|
| Fixed | 10000 | 2560000 | 41255897 | 581701 | 70.922x |
| Shifted | 10000 | 2550000 | 41187333 | 583334 | 70.606x |

Distant fixed direct queries: 249,784 ns for 4,096 (~60 ns/op as printed).

Distant shifted direct queries: 246,310 ns for 4,096 (~60 ns/op).

No iterative scan to a billionth emission is needed.

The benchmark establishes speed relative to the specific reference iterative engine, not the fastest possible implementation of other generators.

### Individual inverse performance

| Recipe | Queries | Scan candidates | Scan median ns | Modular median ns | Speedup |
|---|---:|---:|---:|---:|---:|
| Fixed | 128 | 2048 | 117620 | 12350 | 9.523x |
| Shifted | 128 | 524288 | 28891418 | 28627 | 1009.236x |

Fixed: one reachable target, one matching index across the workload.

Shifted: 128 reachable targets, 342 matching indices.

Baseline preconstructs a model; modular inverse includes its own model construction.

The scan is uncached. A precomputed rank->index table could be faster for repeated fixed-period queries; it was not the compared algorithm.

### Joint inverse performance

| Recipe | Grid seeds | Constraints | Scan median ns | Intersection+grid median ns | Speedup |
|---|---:|---:|---:|---:|---:|
| Fixed | 4100 | 8 | 383069 | 18006 | 21.274x |
| Shifted | 4100 | 16 | 388786 | 26622 | 14.603x |

Both grids had three matching sampled seeds.

The exact domain counts are 350,896 fixed and 475,628 shifted.

Both exact solutions had one span.

The full domain counts come from the mathematical interval solver; do not claim a full-domain brute-force scan was performed.

The baseline constructs a model per grid seed and may exit early on mismatch; the mathematical path constructs one report then checks grid membership.

### Canonical indexing performance

| Recipe | Prefix | Selectors | Bits | Build median ns | Queries | Unrank median ns total | Rank median ns total |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fixed | 8 | 12240 | 14 | 1354 | 4096 | 2841298 | 276789 |
| Shifted | 2048 | 3133440 | 22 | 277470 | 256 | 52834979 | 1618001 |

Fixed unrank ~693 ns/op, rank ~67 ns/op.

Shifted unrank ~206,386 ns/op, rank ~6,320 ns/op.

Shifted unrank total min 37,193,460 ns and max 99,109,149 ns; note timing variability.

The shift in rank/unrank cost is explained by the larger number of representative boundary bases.

Fixed logical base storage 32 bytes; shifted 8,192 bytes.

Inline struct size on measured host 96 bytes in both cases.

### Descriptor performance and exact size

| Mode | Input bytes | Artifact bytes | Encode median ns | Decode median ns | Ledger bits |
|---|---:|---:|---:|---:|---:|
| Native fixed | 24576 | 15 | 1635920 | 227181 | 120 |
| Native shifted | 24576 | 16 | 1789431 | 604233 | 128 |
| Timing binary | 4096 | 6156 | 60840 | 312290 | 49248 |

All reconstructed exactly.

Fixed/shifted sources each contain 4,096 six-byte pairs.

Timing source is a deterministic xorshift-generated 4,096-byte test fixture, not a natural-text compression result.

No original text or binary file is used by the mathematical generator during decode.

### Resource measurement

Benchmark test itself completed in 1.08 s.

`/usr/bin/time -l` reported 1.50 s real.

Maximum resident set size 2,244,608 bytes (~2.14 MiB).

Peak memory footprint 1,622,016 bytes (~1.55 MiB).

These are process measurements, not isolated per-index allocation measurements.

The benchmark summary was printed again at the end of the command; it is not a second independent benchmark execution.

Full actual benchmark record is appended in Part X.

## 15. M6a.1: doctest issue and corrected baseline

The initial full workspace run after M6a executed all 352 ordinary passing tests and one intentionally ignored benchmark, but failed one Rust doctest.

The failure was in a documentation formula in `math/capacity.rs`:

```text
///     (boundary - base) mod Q
```

The indented doc text was interpreted as Rust code.

The minimal repair changed it to inline code:

```text
/// `(boundary - base) mod Q`
```

This was a documentation-only correction, not an algorithm change.

The follow-up doctest command had zero discovered doctests and zero failures.

The full corrected workspace run then ended:

```text
TOTAL passed=352 failed=0 ignored=1
Evidence directory: /tmp/k8dnz-m6-final.FpTE4I
```

The old log's doctest failure must not be ignored or treated as the final state.

The corrected M6a.1 run supersedes it.

## 16. M6b: consolidation and published state

`docs/vision-math-v1.md` was supplied as the consolidated mathematical specification and evidence summary.

It documents the reference model, math, descriptor formats, benchmark results and limitations.

The user preserved the M6 evidence under `docs/vision-evidence-v1/`.

The copies succeeded and the following SHA-256 hashes were printed by the user's Mac:

```text
dbf96c8fd4514c74e3b6780509238606f98e05a12da37b76ad5fddd92afa92c2  docs/vision-math-v1.md
a2843c6d29a85714624b28ef83982fcbd3fd7cbc81b54a9ea5ba971008594a3e  docs/vision-evidence-v1/benchmark.txt
3f18f0eb9488b24847d0fb31e26e34b7e13659fb907a09eaabbc206a14098479  docs/vision-evidence-v1/environment.txt
9fc8842404763a582a0d716c7289ef3981ad54105d11f143979010298150b5c4  docs/vision-evidence-v1/workspace-tests.txt
```

Evidence filenames and sizes as displayed: benchmark 5.9K, environment 138B, workspace 113K.

The original evidence directories were:

```text
/tmp/k8dnz-m6.5pKWy6/environment.txt
/tmp/k8dnz-m6-final.FpTE4I/workspace-tests.txt
/tmp/k8dnz-m6-bench.VHFdwt/benchmark.txt
```

Those copies are already reported successful; do not redo them unless needed.

The user chose to commit and push to main manually.

Reported commit: `c984b5a`.

Parent transition shown by push: `ab870f8..c984b5a main -> main`.

Repository: `github.com:Y3LLOWVESTS/K8DNZ.git`.

Commit summary: 26 files changed, 11,231 insertions, 1 deletion.

The line count includes documentation and evidence logs, not just Rust source.

The user used the following commit description:

> Reconstructed and mathematically verified the original Cadence mechanism, implementing fixed-frustum dynamics, deterministic color emissions, closed-form evaluation, modular inversion, exact sequence capacity analysis, and standalone reversible encoding, with 352 workspace tests passing.

This is an important reproducible checkpoint, not proof that the original experience has one unique physical mathematical explanation.

No Git commands are needed from the assistant to preserve this known checkpoint.

---

# Part V — M7a completed: field characterization

## 17. Why we started M7

M1–M6 made the existing mechanism invertible and mathematically tractable.

The current restriction is the provisional traveling spectrum's use of one effective hue coordinate.

The original account specifies orderly changing colors on one surface, not a mandatory complementary hue law.

We can investigate alternate field laws while preserving mechanics.

M7a deliberately changed no production code.

The purpose was to fully understand the existing field at every height, before attempting an extension.

## 18. M7a mathematical results

At a fixed height, let D and b be the height displacement and brightness.

Let `F(p,j,N,t,s)=RGB_b((p+D+Wt+s) mod Q)`.

The following exact identities hold at any valid height:

```text
F(p,j,N,t,s)=F(p,j,N,0,s+Wt)
F(p,j,N,t,s)=F(0,j,N,t,s+p)
F(p,j,N,t,s)=F(p+d,j,N,t,s-d)
```

All phase and seed sums in these expressions are modulo Q.

They hold for both samples of an antipodal pair as well.

The field's angular position, time and seed contributions are interchangeable as hue offsets at a fixed height.

Do not infer that compensating a seed also changes the actual mechanical alignment or preserves a different trajectory.

### Full alphabet at one brightness

At b in [128,255], define K_b=6b.

For hue h, rank k=floor(K_b*h/Q).

The sector equals floor(k/b).

The up step equals k mod b, and down=b-up.

This follows from taking the sector and fractional piece of 6h/Q before multiplying the fraction by b; b is an integer.

Every rank has a nonempty half-open raw interval `[ceil(kQ/K_b),ceil((k+1)Q/K_b))`.

The intervals partition Q exactly.

Widths are floor(Q/K_b) or ceil(Q/K_b).

The rank colors are distinct: one channel is zero, another is b, and the remaining one follows the sector ramp; the boundary convention avoids duplicate corner values.

The antipodal sample equals b minus each channel of the first.

Therefore the number of distinct ordered antipodal pairs at brightness b is exactly 6b.

### Combined surface alphabet

Brightness is recovered as the maximum of the three channels of either RGB sample.

Thus distinct brightness levels have disjoint color alphabets.

The minimum brightness is 128 and maximum 255, all 128 values reachable.

```text
sum_{b=128}^{255} 6b
=6*128*(128+255)/2
=147072
```

This is ~17.17 bits of selection capacity across the union of surface pairs.

It is not the authorized upper-rim emission alphabet.

At the top, only b=255 is sampled for emission; its alphabet stays exactly 1,530.

No path sampling or additional emission mode was introduced.

### Reference climb multiplicities

For N=128:

B(0,128)=128.

For 1<=j<=128, floor(127j/128)=j-1 except at j=128 where it equals 127, still j-1.

Hence B(j,128)=127+j for positive j.

There are 129 discrete climb states.

b=128 occurs at j=0 and j=1.

b=129..255 each occurs once.

At bottom and step one the hue displacement differs, but a compensating seed gives the same RGB pair.

At step two brightness differs, so its pair cannot match one at b=128.

The height ambiguity is an exact model property, not an error.

M7a uses N=127 as a diagnostic to enumerate each brightness exactly once with j=b-128.

This does not change the fixed reference N=128.

### Temporal coverage at each brightness

W=5Q/4096; 5 is coprime to 4096.

As t traverses 0..4095, temporal hue offsets permute every point of a uniform lattice of spacing g=Q/4096=1,048,576.

Adding a fixed position, seed and height shift translates that lattice.

For K_b<=1530<4096, each rank interval is wider than the lattice spacing.

Therefore all 6b ranks appear for any fixed position, height and seed over one field period.

The exact count in each rank is floor(4096/K_b) or ceil(4096/K_b).

To justify the floor/ceil bound with integer quantization, lattice points are integer raw hues. Membership in the rounded integer interval is equivalent to membership in the underlying half-open rational interval `[kQ/K_b,(k+1)Q/K_b)`. Its length in lattice spacings is exactly 4096/K_b.

A uniform periodic lattice has either floor or ceil of that length in any such interval.

If r=4096 mod K_b>0, exactly r ranks attain the higher count because the sum of all counts is 4096.

| Brightness | Ranks | Min hits | Max hits | Higher count ranks |
|---:|---:|---:|---:|---:|
| 128 | 768 | 5 | 6 | 256 |
| 191 | 1146 | 3 | 4 | 658 |
| 255 | 1530 | 2 | 3 | 1036 |

These multiplicities concern unrestricted temporal sampling, not the mechanics that authorize emissions only every T ticks.

### Symmetries and exact fundamental period

At fixed height:

F(p+H)=b*ones-F(p).

Adding H to phase swaps an ordered pair.

Adding H to seed swaps an ordered pair.

Adding 2048 to the tick shifts hue by 5H=H mod Q and swaps an ordered pair.

Adding 4096 to tick repeats the field exactly.

A pair cannot equal its swapped version under this field: one color has at least a zero and a b channel, b>0, so it cannot equal its complement.

The fundamental period of a periodic sequence divides any full period, here 4096.

Every proper divisor of 4096 divides 2048.

The half-period swap rules out every such divisor.

Thus 4096 is the exact fundamental temporal period for fixed position and height.

A sampled mechanical period is a separate quantity and may be smaller.

### Symmetric and antisymmetric decomposition

Use doubled components to avoid fractions:

```text
E2(p)=F(p)+F(p+H)
O2(p)=F(p)-F(p+H)
E2(p+H)=E2(p)
O2(p+H)=-O2(p)
F(p)=(E2(p)+O2(p))/2
F(p+H)=(E2(p)-O2(p))/2
```

For fixed-v1, E2=(b,b,b), independent of p,t,s at a fixed height.

All angular and temporal variation at that height is in O2.

This is the precise mathematical limitation that motivates M7b.

It does not follow that every nonconstant E2 automatically increases alphabet capacity or improves compression.

A field could have nonconstant E2 yet depend on the same one-dimensional phase.

We need to analyze independent degrees of freedom and actual reachable quantized pairs, not simply count wave terms.

## 19. M7a test file and acceptance results

New files:

```text
crates/k8dnz-core/tests/vision_field_characterization.rs
docs/vision-field-m7a.md
```

The six integration tests use the actual public `k8dnz_core::vision::color_at` implementation and an independent canonical-rank formula.

No production source modifications were intended or required.

### Test 1: `vision_field_exact_surface_alphabet`

For b=128..255 choose j=b-128, N=127.

For each canonical rank form exact low and high boundaries.

Compute actual phase by compensating the height shift.

Sample first raw hue, last raw hue, and preceding raw hue (wrapping around zero).

Compare both antipodal samples against independent rank construction.

Check widths are floor or ceil of Q/K_b.

Sum the widths and require Q.

Require unique pair within slice and across brightness slices.

Check maximum channel equals b, minimum channel equals zero.

Check all three sums equal b and a swap changes the pair.

Observed: 147,072 boundaries, 147,072 distinct pairs, 441,216 probes.

These are all quantization cells and selected boundary-adjacent probes, not exhaustive enumeration of every raw hue at every brightness.

### Test 2: `vision_field_reference_climb_brightness`

N=128, sample all 129 j states.

Compare max channel against 128+floor(127j/N).

Require 128 distinct brightnesses, b=128 occurring twice and all others once.

Require sum of distinct brightness alphabets equals 147,072.

Observed: all assertions passed.

### Test 3: `vision_field_phase_time_seed_equivalence`

Use seed 0x12345678.

Traverse all 4,096 tick residues with varied phases.

Use j in [0,1,32,64,127,128].

Compare time-as-seed, phase-as-seed and compensated phase/seed pairs.

Verify every time offset distinct.

Also exercise tick values up to u64::MAX safely via modulo reduction.

Observed: 73,728 tested equivalences plus additional maximum-tick checks.

### Test 4: `vision_field_exact_temporal_coverage`

Use fixed diagnostic phase 0x89ABCDEF and seed 0x13579BDF.

Enumerate all 4,096 ticks for each of 128 brightness values.

Count unique ordered pairs and hit multiplicities.

Check lower/middle/upper reported examples.

Observed: 524,288 samples, complete coverage at all brightness levels.

This verifies one set of translated lattice coordinates exhaustively across ticks and brightness; the universal statement for all translated phases follows from the lattice proof.

### Test 5: `vision_field_antipodal_temporal_symmetry`

All 128 brightness levels.

Five phases including zero, one, 0x12345678, H, u32::MAX.

Six tick cases including wrap and near-maximum checked time.

Verify phase half-turn, seed half-turn and time half-period swaps.

Verify full-period recurrence.

Verify doubled component identities using signed i16.

Observed: 3,840 states, all passed.

### Test 6: `vision_field_height_alias`

N=128, j=0 vs j=1, same brightness b=128.

Test every one of 768 ranks with seed compensation for D shift.

Compare j=2 with compensated hue but distinct brightness; must differ.

Observed: 768 equivalent pairs and distinct next-brightness samples, all passed.

## 20. M7a installation mishap and repair

The first isolated compile failed because the complete Bash creation block was pasted into the `.rs` file.

Exact errors included:

```text
error: character literal may only contain one codepoint
 --> crates/k8dnz-core/tests/vision_field_characterization.rs:5:66
5 | cat > crates/k8dnz-core/tests/vision_field_characterization.rs <<'EOF'
error: expected one of `!` or `::`, found `/`
 --> crates/k8dnz-core/tests/vision_field_characterization.rs:1:4
1 | cd /Users/mymac/Desktop/K8DNZ
```

This was not a mathematical failure.

A repair command backed up the malformed file, extracted from the first Rust `use std::collections::{BTreeMap, BTreeSet};` through the first exact closing `EOF`, verified six test annotations, copied the extracted Rust and ran rustfmt on that file only.

Backup directory: `/tmp/k8dnz-m7a-repair.wh0LeQ`.

The documentation file was inspected with head/tail and appeared correctly formatted, without the shell wrapper.

The user also ran `cargo clean`, so the subsequent successful test compiled dependencies and core fresh.

Do not repeat the repair on the already repaired file; the extraction deliberately assumes a wrapper is present.

Do not clean again merely because a new patch starts.

### Actual isolated result

```text
M7A_SYMMETRY states=3840 half_period_swaps=true full_period_repeats=true constant_even_component=true
M7A_SURFACE brightness_levels=128 distinct_pairs=147072 boundaries=147072 boundary_probes=441216
M7A_TEMPORAL_SLICE brightness=128 alphabet=768 min_hits=5 max_hits=6
M7A_TEMPORAL_SLICE brightness=191 alphabet=1146 min_hits=3 max_hits=4
M7A_TEMPORAL_SLICE brightness=255 alphabet=1530 min_hits=2 max_hits=3
M7A_TEMPORAL_COVERAGE brightness_levels=128 samples=524288 complete_coverage=true
M7A_HEIGHT_ALIAS equivalent_slices=0,1 equivalent_pairs=768 different_brightness_separable=true
M7A_EQUIVALENCE identities=73728 distinct_time_offsets=4096 maximum_tick_verified=true
M7A_REFERENCE_CLIMB states=129 brightness_levels=128 repeated_brightness=128 surface_alphabet=147072
test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.24s
Evidence directory: /tmp/k8dnz-m7a.XRtOuy
```

This excerpt preserves the substantive output lines; the terminal also included test-name prefixes, `ok` lines and duplicated grep summary.

### Full workspace result

The complete workspace was rebuilt after the clean and ran all targets.

The core library target had 96 tests, of which 95 are the new vision tests and one is preexisting.

The new integration suite had six tests and passed in 0.62s in the full run.

The CLI vision tests and both golden stream tests remained green.

The release benchmark remained intentionally ignored.

All doc-test targets passed.

Final summary:

```text
TOTAL passed=358 failed=0 ignored=1
Evidence directory: /tmp/k8dnz-m7a-workspace.ix9D4e
```

Source: `Pasted text(20261213-184043).txt`, final summary lines 2611–2620 (conversation display numbering).

The user asked whether to conclude the session; we agreed because M7a now has a fully passing acceptance gate, and M7b is a distinct research phase.

### Warning triage

Known legacy warnings still occur:

- unused `same_free`, `same_lock`, `same_quant` imports in `recipe/format.rs`.
- unused `gen_pred_stream_with_omega` in `lane/mod.rs`.
- unused variables in old ApexTrace tests/CLI.
- legacy dead fields/functions in law-program code.

They are warnings, not test failures in this log.

Do not run broad automatic `cargo fix` during M7b to remove them.

The old code is outside the present research scope.

---

# Part VI — What the project has proved, and what it has not

## 21. Accurate scientific claims

Verified: a deterministic fixed-geometry state machine obeys the specified integer reference trajectory and produces the expected bytes.

Verified: direct modular contact and closed-form motion match the sequential engine across tested cases.

Verified: inverse emission indices, individual seed intervals and joint constraints match test oracles.

Deduction plus verification: the exact fixed-v1 family counts follow from the rank-boundary mathematics.

Verified: canonical indexing can select reachable native sequences without serializing a redundant raw seed.

Verified: native sequence descriptors decode exactly in practical standalone tests.

Verified: every arbitrary byte and every two-byte message can be represented losslessly by the K8T1 timing mapping.

Verified negative: the specified consecutive shared-seed byte mapping cannot represent any two-byte message under fixed or shifted recipe.

Verified negative: K8T1 expands arbitrary input; it does not compress it.

Verified: the current field's union of brightness-dependent antipodal alphabets has 147,072 pairs.

Deduction plus verification: temporal lattice coverage and exact complement symmetry explain the current field's limitations.

Not verified: that any of these mathematical tools are novel relative to the literature.

Not verified: superior practical compression on an independent corpus using the new mechanism.

Not verified: that the original vision specifies these exact numbers or field law uniquely.

Not verified: cross-architecture reproducibility beyond current local debug/release evidence.

Not verified: a visually reviewed renderer of the actual trace.

Not verified: an acoustic interpretation of the hum.

## 22. Honest compression results

### Native fixed-v1 sequences

A 24,576-byte stream of 4,096 native RGB pairs was represented in a 15-byte K8S1 file and decoded exactly.

Reduction = 1-15/24576 = 99.93896484375%.

Ratio = 24576/15 = 1638.4:1.

The source is a highly periodic member of the decoder's built-in family.

### Native shifted-v1 sequences

A 24,576-byte stream of 4,096 native RGB pairs was represented in 16 bytes and decoded exactly.

Reduction = 99.9348958333%.

Ratio = 1536:1.

The source belongs to the shifted native family, not arbitrary text.

### Arbitrary binary timing representation

4,096 bytes => 6,156 bytes => exact reconstructed 4,096 bytes.

Expansion = (6156-4096)/4096 = 50.29296875%.

This shows representation/reversibility, not compression.

### Why the distinction matters

A mathematical program that regenerates a known structured sequence is a legitimate compression description of that sequence.

A large compression ratio on a generator's own output is expected when the source has a short algorithmic description.

It does not establish that independently supplied data belongs to the same family or can be economically mapped into it.

The decoder's built-in shared law is part of the experiment's assumptions.

A target-specific law hidden in the decoder is not a valid general-purpose comparison.

## 23. Historical compression research remains separate

The older README states a best 701-byte program-only/pure-body artifact for 4,201-byte Genesis1, approximately 83.3% reduction, with zero selected overrides and bridge segments.

The December 11 build plan also records a different 1,529-byte standalone ARK1 result with 1,407 override bytes.

The old compact replay path may contain compressed materialized target content.

Do not combine these historical numbers with fixed-v1 measurements or claim they validate its field or mechanics.

The original target was a 247,737-byte Genesis text reconstructed from an artifact <=2,048 bytes, with a general decoder and no corpus embedded.

That target requires approximately 99.173% reduction or 120.97:1 ratio.

It remains an ambitious research objective, not an achieved result or guaranteed feasible milestone.

The older suggested 92–95% goals for Genesis1, later Genesis2–5 generalization and cascading compression are historical priorities, not immediate M7 tasks.

Preserve their evidence and code; leave optimization suspended until the new mechanism's field research is understood.

## 24. Information theory and model accounting

A fixed recipe with an s-bit seed produces at most 2^s distinct outputs of any specified length.

A 32-bit seed cannot specify more than 2^32 distinct outputs of any fixed length, regardless of the number of generated ticks, apparent complexity or output bytes.

Quantization often reduces this number further, as the exact M5a counts show.

Two RGB colors can contain at most 48 raw bits as a data object, but the current generator can reach only 1,530 upper pairs (~10.58 bits of selection capacity).

If two six-sector colors were independently selectable at top, the pair alphabet could reach 1530^2=2,340,900 possibilities (~21.16 bits).

Two unrestricted RGB colors would have 2^48=281,474,976,710,656 possible ordered pairs.

These are theoretical alphabets of different constraints, not proofs of reachable sequences, and the unrestricted RGB alphabet is not reachable solely by choosing a 32-bit seed at a fixed tick.

Additional field complexity consumes seed, law or selection information if it is variable between artifacts.

Time is an input coordinate, not a source of free encoded information.

A decoder that searches for matching output requires enough information to know which candidate is the intended output.

The existence of an occurrence in a long stream does not eliminate the cost of its address.

### General counting limit

There are 2^n binary strings of length n.

There are only 2^n-1 strings of all shorter lengths combined.

No lossless injective encoding can shorten every n-bit input.

For fixed decoder/model and a maximum descriptor size D bytes, the number of descriptors of length at most D is finite, at most the sum of 256^k for k=0..D.

Long outputs may have short descriptions, but most arbitrary strings do not.

A mathematical generator cannot evade this counting limit.

### Actual cost equation

```text
C_total = C_format + C_recipe + C_seed + C_count
        + C_selection + C_mapping + C_schedule
        + C_corrections + C_padding + C_integrity
        + other decoder-essential metadata
```

Measure final file bytes, not just payload bits.

For a fixed shared format, its common decoder code is not charged per object in ordinary codec comparison; any target-specific model or data must be counted and disclosed.

The full deployed decoder/model size can be recorded as a separate metric.

A new compression claim requires byte-perfect reconstruction and C_total below original file size on independently specified data.

A competitive claim further requires comparison with meaningful baselines using equivalent lossless conditions.

## 25. Engineering assessment at this checkpoint

Earlier session assessment was qualitative: mathematical foundation 9/10, research prototype 7/10, practical codec progress 4/10, original extreme-compression objective 2/10.

Those are subjective engineering ratings, not measured probabilities or percentages of project completion.

The session itself was assessed 9/10 because we completed a substantial verified mathematical milestone with a stable workspace.

The useful achievement is exact understanding and falsifiability, not the isolated high native compression ratio.

We should continue the research with defined stopping conditions and evidence that added complexity improves useful capacity or description cost.

Do not assume progress is linear or a breakthrough is inevitable.

---
# Part VII — M7b research plan (proposed, not implemented)

## 26. Research question and explicit boundaries

M7b is a mathematical design milestone.

Do not replace fixed-v1, do not introduce a new production field format, and do not resume fitting compression targets during this milestone.

The central question is how a single evolving field can allow two antipodal dots to obtain more expressive color relationships while retaining a mathematically tractable inverse.

The original description supports changing orderly colors. It does not specify a spectrum-only law, exact amplitudes, a specific harmonic count, an RGB color space, a particular seed structure, or independent color generators for each dot.

The candidate laws below are engineering hypotheses, not recovered details of the user's vision.

A future field should preserve one shared function of spatial location, height, absolute tick and explicit model parameters.

The existing reference stays reproducible and separately named.

A successful candidate must be analyzable rather than merely visually complex or random-looking.

A mathematically richer field can still be unsuitable for compression if it has an expensive inverse, overly large parameter description, or poor relationships to independent data.

### Distinct questions to keep separate

1. Does the new field violate the old complement relation?
2. Does it support more quantized pairs at a fixed height and tick across all allowed seeds?
3. Does one fixed seed visit more pairs across actual emission times?
4. Does it support a larger family of ordered sequences across seeds?
5. Can a desired pair or sequence be inverted efficiently?
6. Can its outputs be indexed canonically, without storing redundant seed information?
7. Does it improve the total description cost on independently supplied data?

These are not equivalent objectives.

An affirmative answer to question one is not sufficient evidence for question two.

An affirmative answer to question two does not prove that one seed covers the full alphabet.

An affirmative answer to question three does not prove that target sequences are jointly reachable.

An affirmative answer to question four does not imply that the selector is smaller than the target data.

Question seven ultimately matters for codec usefulness, but it is deliberately downstream from the mathematical work.

## 27. General antipodal decomposition

For an integer scalar or vector surface function F(p), define:

```text
E2(p) = F(p)+F(p+H)
O2(p) = F(p)-F(p+H)
```

The height, tick and seed arguments are held fixed in these expressions.

Under a half-turn translation:

```text
E2(p+H)=E2(p)
O2(p+H)=-O2(p)
```

These equations follow by substituting p+H and using p+2H=p modulo Q.

The inverse equations are:

```text
F(p)=(E2+O2)/2
F(p+H)=(E2-O2)/2
```

For a channel restricted to integer values 0..b, an arbitrary proposed E2/O2 pair is valid precisely when:

```text
0 <= E2 <= 2b
abs(O2) <= min(E2,2b-E2)
E2 mod 2 = O2 mod 2
```

The parity condition ensures both divisions by two are integral.

The magnitude condition ensures both recovered values lie in range.

These conditions apply independently per channel for unrestricted RGB in the range 0..b.

A spectrum-only RGB model additionally requires both samples to lie on the six-sector boundary of its color cube.

That extra constraint is not captured by the channel bounds alone.

### Field harmonic interpretation

If a periodic spatial wave G has argument `k*p+phase` modulo Q, then a half turn of p translates its argument by kH.

For even k the argument is unchanged modulo Q.

For odd k the argument shifts by H.

If G(x+H)=-G(x), an even harmonic of G is antipodally symmetric and an odd harmonic is antisymmetric.

This is the exact integer analogue of the usual half-turn parity of Fourier harmonics.

We do not need trigonometric floating-point evaluation in the engine.

A triangular wave with exact half-turn antisymmetry is sufficient for first experiments.

Do not import the old `tri_wave.rs` unchanged into this analysis; its actual range and prior conventions differ from the candidate below.

### A critical subtlety

Adding an even modulation to the scalar hue is NOT sufficient to break the fixed-v1 complementary hue relationship.

For example:

```text
h(p)=p+u+G(2p) mod Q
h(p+H)=p+H+u+G(2p) mod Q
```

Then `h(p+H)=h(p)+H`, so the RGB complements remain exact with the same brightness law.

This is a useful negative control for M7b.

Even/odd decomposition of the RGB field is not identical to even/odd decomposition of the scalar hue coordinate.

To change the hue difference between antipodal samples, introduce a nontrivial antisymmetric hue displacement, change brightness/color law, or design a direct channel field satisfying the integer range constraints.

A nonconstant symmetric RGB component is a consequence to measure, not a guarantee that any chosen wave term will produce it.

## 28. Candidate A — two-phase shared hue law

This is a proposed mathematically simple experiment for M7b, not a selected production field.

Keep Q,H,N,D(j,N), the existing brightness law and six-sector RGB quantizer.

Define a signed spatial triangular function:

```text
p0 = integer representative of p in [0,Q)
d = min(p0,Q-p0)
tri(p) = H-2*d
```

The value range is [-H,H].

At p=0, tri=H.

At p=Q/4, tri=0.

At p=H, tri=-H.

At p=3Q/4, tri=0.

At the wrap back to zero, tri returns to H.

For every p, `tri(p+H)=-tri(p)` exactly.

The unquantized piecewise-linear interpolation is continuous around the circular coordinate.

Define common hue offset u and signed differential amplitude v.

For example:

```text
h(p,j,N,t) = (p + D(j,N) + W*t + u + trunc(v*tri(p)/H)) mod Q
```

The explicit temporal term can be reduced modulo 4096 before multiplication.

Use signed widened integer multiplication for v*tri(p).

Truncation toward zero is one candidate rounding rule; it preserves exact negation when the sign flips.

Document it explicitly, especially for negative values. Floor rounding would not have the same odd-symmetry behavior at nonintegral products.

Use `rem_euclid(Q)` or an equivalent carefully checked wrap for signed values before conversion to u32.

At p=0 and p=H the triangular product divides exactly.

At the top, let c=Q/4+W*t+u modulo Q. Then:

```text
h_A = c+v mod Q
h_C = c-v+H mod Q
```

These endpoints preserve the same shared-surface law; neither function has a dot ID argument.

The opposite location is sampled by replacing p with p+H.

When v=0 and u=s (using a full raw u32 common phase), the field reduces to the original law. A split-seed experimental family may restrict the values of u and therefore is not a drop-in replacement for arbitrary v1 seeds.

The hue difference is `H-2v mod Q` at the reference endpoints.

When v=Q/4, the hues coincide.

When v is zero or a multiple of H, they are complementary.

An equal-color pair is possible in this candidate; fixed-v1 cannot emit one.

This would prove a concrete extension of the complement relationship, not independent-file compression.

### Full-phase idealization and kernel

Temporarily allow u and v independently across Z/QZ.

At fixed height/tick, absorb the common known offset into c.

The map from (c,v) to (h_A,h_C-H) is:

```text
(c,v) -> (c+v,c-v) mod Q
```

Its determinant is -2, not a unit modulo the even modulus Q.

It is not a bijection on the full raw two-phase space.

The kernel consists of (0,0) and (H,H).

The image has Q^2/2 raw ordered phase pairs, exactly those with equal parity of the two phase representatives (after the known even H shift).

This matters for any inverse; dividing by two modulo Q without accounting for parity and the two solutions is wrong.

The RGB rank bins are much wider than one raw unit, so both parities are present in every bin.

Consequently every ordered pair of top spectrum ranks can be reached across the unrestricted two-phase domain.

This claim follows from choosing same-parity representatives and solving the two linear equations; it does not assert that all such pairs are reachable along one time trajectory.

A full pair of 32-bit phases would use 64 parameter bits, which is unnecessarily large for the one-pair target and may be costly to serialize.

M7b should first examine a smaller 32-bit total parameter family.

## 29. Candidate A with a fixed 32-bit seed budget

### Parameter lattice

Let L=2^16=65,536.

Let the seed's upper 16 bits select u_idx in [0,L).

Let the lower 16 bits select a differential phase v_idx in [0,L), interpreted as a centered signed representative when used in the spatial formula.

Set:

```text
u = u_idx * L
v = signed16(v_idx) * L
```

Use explicit sign extension or a documented mapping rather than relying on accidental narrowing behavior.

A full 32-bit seed has L^2=2^32 possibilities.

The raw phases are both constrained to the lattice of spacing L.

At the top, D=Q/4 and W*t are multiples of L, since W=5*2^20.

Thus the top landing phases can be written in units of L as:

```text
x = (a+u_idx+v_idx) mod L
y = (a+u_idx-v_idx+L/2) mod L
```

where a is the known top height/time offset in lattice units.

For the other allowed landing orientation, the ordered pair is swapped by evaluating the same field at H and 0.

The lattice map has the same two-element kernel and equal-parity image as the full-phase idealization.

No need to add more seed bits simply to make two top hue ranks selectable.

### Constructive exact rank-alphabet proof (proposed deduction)

A top rank k corresponds on this lattice to integer coordinates:

```text
J_k=[ceil(k*L/1530),ceil((k+1)*L/1530))
```

Every interval contains 42 or 43 lattice coordinates.

Every interval therefore contains both even and odd representatives.

For any target rank pair (k_A,k_C), choose x from J_A and y from J_C with equal parity.

Because L/2 is even, x+y-L/2 is even.

Because x-y+L/2 is even, both half sums are ordinary integers.

Choose one modular solution:

```text
c_idx=(x+y-L/2)/2 mod L
v_idx=(x-y+L/2)/2 mod L
u_idx=c_idx-a mod L
```

All divisions in this construction are exact integer divisions before modular reduction.

A second equivalent raw phase solution is obtained by adding L/2 to both c_idx and v_idx.

Convert the chosen u_idx and v_idx to the split seed.

Forward-sample both endpoints and recover the requested ranks.

Therefore this candidate has exactly 1530^2=2,340,900 possible ordered spectrum pairs at a fixed top sampling tick across its 32-bit seed domain, if implemented as specified.

The upper bound is simply the Cartesian product of the two spectrum alphabets; the constructive argument attains it.

This is an analytical research lead, not yet a test result or a promise that M7c will use this design.

### Why this candidate is worth studying

It provides a clean control case with a much larger pointwise alphabet and a direct constructive inverse.

It preserves a common field, not separate per-dot generators.

It needs no floating-point calculations.

It has a small bounded spatial function.

It has a concrete 32-bit parameter budget, so its capacity claims can be compared fairly to fixed-v1.

It preserves existing mechanical event times by construction if connected only at the field sampling layer.

It also exposes important limitations immediately.

### Why this candidate is not automatically sufficient

At a fixed seed, v is constant.

The two top hue phases are shifted together by the same temporal term.

The hue difference is constant at the reference landing coordinates.

Thus one seed's ordered output over time still follows a one-dimensional curve in the two-hue space.

It cannot visit all 2,340,900 rank pairs within a 4,096-sample period.

The fixed-v1 mechanical cycle still samples just 16 time phases before raw field recurrence.

The shifted diagnostic samples 4,096 temporal phases; at most 4,096 different pairs can occur, and potentially fewer.

Across a full continuous common phase with fixed differential phase, the number of rank transitions is at most the union of two translated 1,530-boundary sets, so no more than 3,060 distinct pairs occur along that curve.

Quantization collisions can reduce actual counts.

Different seeds can share the same raw endpoint phases because of the two-element kernel, and additional quantization equivalences can occur.

At fixed length the entire output family cannot exceed 2^32 (and for top samples of this exact candidate with fixed orientation, the endpoint kernel implies a stronger upper bound of 2^31).

Intermediate surface samples need not be equivalent under that endpoint kernel; the stronger bound concerns upper-rim emission sequences only.

A large pointwise alphabet is not the same as a useful family of long sequences.

This candidate may be a good M7b analytical benchmark even if a more dynamic alternative is eventually chosen.

## 30. Candidate B — time-varying differential wave

This is a separate research option, not a requirement or implemented design.

Instead of a constant v, permit a deterministic signed amplitude v(t) driven by an additional temporal wave.

For example, combine a fixed seed-dependent differential phase with a periodic triangular modulation, or modulate the antisymmetric spatial wave's amplitude by an integer periodic function of tick.

Do not choose an unbounded amplitude that makes integer range or wrap behavior ambiguous.

Do not use a sawtooth reset that causes a hidden discontinuity in the middle of the surface unless it is an intentional documented field property.

A bounded triangle with exact modular phase can avoid a large seam jump.

The common and differential contributions should have independently analyzable phase periods.

A model with two temporal periods that are both powers of two has joint state period equal to the larger period, not their product.

If choosing coprime time periods to increase recurrence, account for absolute clock multiplication, and use overflow-safe lcm arithmetic.

A long temporal period is not equivalent to a large reachable alphabet or high entropy.

For a candidate with time varying v(t), top hue difference becomes `H-2v(t)`.

This may allow one seed to explore additional relationships over time.

Measure exactly how many pairs and sequences are reached, rather than estimating from nominal frequencies.

The first proof target is tractable independent phase dimensions; the second is efficient inversion.

Avoid an arbitrary hash or PRNG of t that destroys the mathematical structure simply to make the output seem more varied.

### Candidate C — direct channel decomposition

An alternative is to specify bounded E2 and O2 vectors directly using integer symmetric/antisymmetric waves.

The range and parity conditions in section 27 are mandatory if both RGB values are to be integers in range.

Clipping can hide noninvertibility and create large collapsed regions; if used, explicitly quantify them.

This candidate need not restrict each RGB color to the six-sector spectrum.

A wider color cube has a higher theoretical alphabet but may greatly complicate exact inverse and rank/unrank.

Do not start with all 48 bits of unrestricted output as a goal; start with the simplest law whose independent capacity can be proved.

### Candidate comparison criteria

| Criterion | Fixed-v1 | Candidate A | Candidate B | Candidate C |
|---|---|---|---|---|
| Shared field | Yes | Proposed yes | Required | Required |
| Exact fixed geometry | Yes | Unchanged | Unchanged | Unchanged |
| Same motion | Yes | Unchanged | Unchanged | Unchanged |
| Complement relation | Exact | Not generally | Not generally | Depends on law |
| Pointwise top spectrum alphabet | 1530 | 2340900 by proposed proof | Unknown until law | May differ |
| Per-seed temporal diversity | Verified | Bounded common-phase curve | To establish | To establish |
| Exact inverse | Verified | Constructive endpoint witness | To establish | To establish |
| Seed budget | 32 bits | Proposed 32 bits | Choose and account | Choose and account |
| Production readiness | Reference | None | None | None |

M7b should select one narrow candidate only after comparing the exact mathematical implications.

No user approval of a specific candidate law is established yet.

## 31. Suggested M7b tests and independent oracle strategy

Keep tests isolated from production field changes in the first mathematics patch.

A possible file is `crates/k8dnz-core/tests/vision_field_wave_math.rs`; this name is proposed, not already created.

A possible document is `docs/vision-field-m7b.md`; this is also proposed.

Do not add them if the live tree already contains a differently named equivalent experiment without review.

### Test groups

- Exact integer triangular wave endpoints, wrap and half-turn negation.
- Even harmonic half-turn invariance for several small even k.
- Odd harmonic half-turn negation for several small odd k.
- Signed multiplication and truncation toward zero at nonintegral values.
- General E2/O2 range and parity constraints and reconstruction.
- Counterexample: even-only hue modulation does not break complementary colors.
- Counterexample: nonconstant symmetric RGB component alone need not introduce an independent dimension.
- Candidate A same-color pair at v=Q/4.
- Candidate A v=0 comparison with v1 for common phases on the candidate lattice.
- Full split-seed forward/inverse endpoint map on a reduced exact lattice.
- Kernel multiplicity exactly two in the reduced raw endpoint space.
- Rank-interval nonemptiness and both parities for every one of 1530 top ranks on the full 16-bit lattice.
- Constructive witnesses for all ordered rank pairs, if practical, or a proof plus independently verified boundary-heavy sample.
- Explicit orientation swap control using the other upper diameter endpoint.
- Maximum tick modulo behavior without raw-clock wrap.
- Maximum phase and amplitude boundaries, including negative amplitude.
- No new output at a mechanically unauthorized tick.
- Unchanged fixed-v1 96-byte hash and all existing regression targets.

### Proposed reduced-grid oracle

Use a small even power-of-two lattice M, e.g. 16 or 32.

Enumerate all (u,v) parameter combinations.

Enumerate all endpoint coordinate pairs (x,y).

Compute the forward mapping and count preimages.

Require zero preimages for opposite parity and exactly two for equal parity.

Independently derive inverse witnesses without calling the forward implementation's helpers.

Check those witnesses against the forward law.

Do not use a reduced lattice too small for a claimed full-rank alphabet; the rank coverage theorem requires each chosen rank interval to have both parities.

For rank tests on a reduced lattice, choose a small compatible K, and explicitly label the reduced experiment.

The reduced-grid test validates modular structure and implementation assumptions; it does not substitute for the full-scale arithmetic proof.

### Full-scale candidate-A witness test

The full ordered rank product is 2,340,900 cases, small enough to consider a release-mode diagnostic without enumerating 2^32 seeds.

For every target (rA,rC), choose the smallest even coordinate in each rank interval.

Use the constructive inverse formula to derive one seed.

Re-evaluate the two endpoint hues using the candidate field, then compute canonical ranks independently.

Assert the result equals the target.

Track failures, elapsed time and bounded memory.

Do not need to store all pairs in a BTreeSet when a constructive witness for every enumerated target establishes surjectivity and the product is an obvious upper bound.

If a full loop is too costly for ordinary debug regression, keep a representative debug test and an explicit release full-domain proof test. Document which was actually run.

No benchmark timing thresholds should become correctness assertions.

### Mathematical proof standards

Use widened integers for products and bounds.

State domain assumptions: Q, lattice, top j=N, tick residue, recipe and orientation.

Distinguish raw coordinate surjectivity from quantized rank surjectivity.

Account for kernel multiplicity; do not accidentally divide a nonunit modulo Q.

Prove or test seam behavior at zero and Q-1.

Check independently whether quantization reduces a period.

If field inversion turns into an exponential search, report it; do not claim the baseline inversion theorem still applies.

If the first candidate increases alphabet but offers no interesting sequence diversity, retain that as a useful result and decide whether Candidate B is justified.

## 32. M7b acceptance gate and M7c transition

Before M7b closes:

- Record at least one rigorous field extension with explicit domain and parameter budget.
- State all assumptions not supplied by the original vision.
- Verify general decomposition identities and validity constraints.
- Include a negative control demonstrating the insufficiency of even-only hue modulation.
- Derive the exact top-rank reachability or a rigorous bound for the selected candidate.
- Derive or bound its period and its fixed-seed pair diversity.
- Distinguish pointwise and sequence capacity.
- Provide an inverse witness or clearly identify why an efficient inverse is unavailable.
- Preserve fixed-v1 outputs and pass the full workspace regression.
- Record actual tests, not predicted counts as if observed.

Only then decide whether to implement the experimental field in M7c.

Do not automatically use candidate A merely because the notes give its mathematics.

The user can decide whether its behavior is consistent with the desired original moving color surface.

### M7c architecture options

The narrowest integration may sample an alternate field from the same validated closed-form trajectory and maintain a separate research API.

Another option is a new explicit model version with a typed field recipe and independent sampler.

Do not globally parameterize every legacy interface until the experimental law proves useful.

Do not change the semantics of `VisionRecipe::ID`, `RecipeId::FixedV1`, `RecipeId::ShiftedV1`, K8S1 or K8T1.

If a new descriptor is later warranted, assign a new version/recipe identifier only after exact inverse and sequence capacity have been established.

A separate model can share `Turn32`, `Rgb`, geometry and mechanical record structures.

It should not depend on the original input text during generation.

Existing `ClosedForm` currently uses fixed-v1 field sampling, so a future adapter must avoid accidentally reading its original emitted pair as though it were the experimental field.

Use the validated terminal positions and tick as inputs to the new sampling law.

The sequential engine and direct engine should agree on the new pair if both are eventually extended, but do not change the existing baseline golden outputs.

---

# Part VIII — Next milestones, experiments, and operational handoff

## 33. M7d through M7g roadmap

### M7d: exact reachable alphabet

For each selected field law determine:

- Full color domain per height.
- Actual pair alphabet at the upper rim.
- Dependence on seed budget.
- Reachability at a fixed tick across seeds.
- Reachability at fixed seed across authorized emissions.
- Distinct intermediate surface samples versus authorized outputs.
- Raw phase or parameter kernel multiplicities.
- Quantization-induced collisions.
- Distribution of preimage sizes.
- Whether canonical rank conversion exists.

Do not infer global coverage from a few pretty examples.

Avoid exhaustive 2^32 or 2^64 seed loops; use exact interval, lattice, modular and geometric arguments wherever possible.

### M7e: period and sequence capacity

Compute the temporal period of each field component and the joint state period.

Sample only real landing events at T,2T,... for the relevant mechanical recipe.

Establish the relation between temporal recurrence and sampled recurrence.

Quantization may collapse distinct phases and shorten observable periods.

Count distinct pairs, duplicate samples and multiplicity histograms per seed.

Determine whether there is any remaining half-period swap or other symmetry.

Prove exact family count for prefixes and arbitrary selected indices when possible.

For multiple phase dimensions, the old one-dimensional boundary union proof may no longer apply.

A two-dimensional parameter domain may be partitioned by families of translated lines or inequalities rather than one-dimensional arcs.

Check whether the same target vector can appear in multiple disconnected cells; if so, counting cells is not automatically counting distinct sequences.

Measure saturation as prefix length grows, not just theoretical maximum from seed bit width.

Keep seed count and distinct output count separate.

### M7f: individual and joint inverse

For each reachable target pair return a witness seed and, if tractable, the complete set or compact description of compatible seeds.

Given a seed, find all matching indices over one emission period.

Given several target pairs at specified indices, solve joint constraints rather than selecting a new seed for each.

A single-point constructive inverse does not prove joint sequence inversion.

Test invalid colors, unreachable targets, overflow, empty constraints, duplicate constraints and wrapping boundaries.

Use exact arithmetic; any approximate solver must not report false reachability.

If a solver returns an approximate candidate, always verify it by forward generation before treating it as a witness.

If the exact feasible set is too complicated, document the limitation and preserve the simpler fixed-v1 alternative.

### M7g: comparison and decision

Compare each accepted candidate against fixed-v1 with identical mechanics and comparable seed budgets.

Measure reachable alphabet, sequence capacity at various lengths, saturation, inversion complexity, inverse runtime, index memory, model parameter bits and generated output costs.

Compare raw sampling and direct emission workloads separately.

Record timing environment and sample variability.

Do not claim a compression improvement based only on more pair possibilities.

Decide whether to retain, revise or reject the candidate before beginning independent-file experiments.

## 34. Later independent-data research, deliberately not current patch

After M7 mathematics, define a small controlled codec experiment before launching a large text optimization search.

The following ladder is a proposal for a later stage, not authorization to resume the legacy optimizers now.

### Level 1 — structured external fixtures

Use externally specified data that does not come from the tested generator: constant runs, alternating bytes, short periodic patterns, simple arithmetic progressions, repeated blocks, deterministic structured text.

Keep generator-native fixtures as positive controls, but do not let them be the only input.

Record exact input bytes and hashes before model selection.

Freeze the training and held-out sets before tuning.

### Level 2 — short independent text and binary fixtures

Choose short text samples and independently generated binary data.

Measure total descriptor sizes, encoding time, decoding time and exact output hashes.

Use both favorable and unfavorable examples, including high-entropy negative controls.

Do not expect a lossless codec to shrink random data universally.

### Level 3 — sequence mapping experiments

Explore a small number of general reversible mappings into field ranks or ordered rank pairs.

Check whether consecutive shared-seed constraints become feasible at useful rates.

Avoid comparing a fixed-v1 direct mapping with a target-specific hand-tuned mapping unless the latter's cost is included.

Distinguish one-pair witnesses from an economically describable sequence.

Test independently selected multi-byte messages exhaustively at small lengths when feasible.

### Level 4 — model/selector/correction tradeoff

If exact shared-seed matching is rare, explore how much correction is required.

Record the cost of seed, recipe, block lengths, index lists, schedules, residuals and headers.

A sparse correction scheme may be worthwhile if its reduction pays for the model cost.

Do not resume dense retained materialization disguised as a mathematical law.

An ordinary transform or entropy coder can be used as a later comparison or component, but its bytes and role must be disclosed.

### Level 5 — competitive baselines

Use source byte size, simple run-length or periodic baselines, gzip and zstd where available, and a suitable alternative for each data type.

Record tool versions and options, including format headers and integrity fields.

Compare complete final artifacts under the same lossless requirement.

If the reference native streams are so simple that a repeat-pattern representation is sufficient, report that comparison too.

Compression of native output is a useful proof of generator closure, not a competitive result by itself.

### Level 6 — generalization and stop criteria

Test held-out files not used in model tuning.

Measure whether any gains survive the cost of the added model and parameters.

If a new field only improves an in-sample example or increases runtime with no net byte gain, report it and reconsider.

Do not scale to the full Genesis objective until smaller independent tests show reproducible useful gains.

Maintain a negative-results register; failed hypotheses narrow the research space.

## 35. Remaining risks and open questions

| Risk / unknown | Mitigation |
|---|---|
| New field overfits vision assumptions | Document provisional laws and user corrections |
| New code overwrites fixed-v1 | Separate model identity and golden regression |
| More colors mistaken for more information | Exact domain/cardinality accounting |
| Pair coverage mistaken for sequence coverage | Joint inversion and sequence count |
| Seed kernel ignored | Explicit modular kernel/parity proofs |
| Nominal period mistaken for observable period | Analyze quantized outputs and actual cadence |
| Larger parameter budget hidden | Count all variable seed/law bits |
| Brute-force search becomes prohibitive | Constructive inverse, lattice methods, bounded tests |
| Candidate has discontinuities | Analyze seam and signed rounding |
| Float dependence enters core | Integer arithmetic and exact test vectors |
| Legacy auto-fixes cause regressions | Keep patch scope and format only changed files |
| Source bundle stale | Request and inspect latest source before edits |
| Evidence lost from /tmp | Copy to dedicated evidence directory |
| Native ratio misrepresented | Explicit source class and standalone proof |
| Old Genesis results mixed with new | Separate historical ledger |
| Visual fidelity unresolved | Deferred read-only renderer and user review |
| Cross-platform determinism untested | Future independent host/build checks |
| Decoder malformed input or resource abuse | Checked sizes, limits and malformed tests |
| Checksum absent in current formats | Disclose; future integrity design if warranted |
| Output write failure leaves partial file | Document current behavior; atomic output later |
| Session context lost | Use this handoff plus fresh codebundle |

### Original-vision questions still open

- Exact tangency and release geometry outside the reference model.
- Original number of free and lockstep turns.
- Exact upper landing orientation and direction.
- Whether each dot changes visually during ascent or only at the rim.
- Nature of the color waves, their frequencies and amplitudes.
- Whether the hum has a mathematical role.
- What happens to the dots after upward departure.
- Whether reset and global time continuity match the original account.

The accepted reference is sufficient for mathematical experiments; none of these questions authorizes inventing details and attributing them to the user.

## 36. Closeout actions before starting another patch

The last user message before this handoff asks for comprehensive carryover notes, not new Rust implementation.

M7a tests are already green.

The remaining tasks are administrative.

### Preserve M7a evidence

The following script is a proposed user-run operation; it has not been executed on the user's Mac in the preparation of these notes.

It copies the two reported temporary logs without overwriting existing evidence, confirms identical copies, and updates the pending status line only if that exact old status remains.

If a temporary directory no longer exists, it fails before changing the documentation; rerun the targeted/full tests to regenerate evidence or use the saved transcripts, labeled accordingly.

Do not alter or replace the M6 baseline evidence.

Paste the whole block into Terminal:

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
src1=/tmp/k8dnz-m7a.XRtOuy/characterization.txt
src2=/tmp/k8dnz-m7a-workspace.ix9D4e/workspace-tests.txt
dest=docs/vision-evidence-m7a
test -f "$src1"
test -f "$src2"
mkdir -p "$dest"
cp -n "$src1" "$dest/characterization.txt"
cp -n "$src2" "$dest/workspace-tests.txt"
cmp "$src1" "$dest/characterization.txt"
cmp "$src2" "$dest/workspace-tests.txt"
grep -q 'test result: ok. 6 passed; 0 failed;' "$dest/characterization.txt"
awk '/^test result:/ {p+=$4; f+=$6; i+=$8} END {printf "TOTAL passed=%d failed=%d ignored=%d\n",p,f,i; if(p!=358 || f!=0 || i!=1) exit 1}' "$dest/workspace-tests.txt"
file=docs/vision-field-m7a.md
old='Status: Mathematical specification; regression pending'
new='Status: Verified; 6 isolated tests and 358 workspace tests passed; 0 failures; 1 benchmark intentionally ignored'
if grep -Fxq "$old" "$file"; then
    backup=$(mktemp -d /tmp/k8dnz-m7a-doc.XXXXXX)
    cp "$file" "$backup/original.md"
    awk -v old="$old" -v new="$new" '$0==old {$0=new} {print}' "$file" > "$backup/updated.md"
    cp "$backup/updated.md" "$file"
    echo "Document backup: $backup/original.md"
else
    grep '^Status:' "$file"
fi
ls -lh "$dest"
shasum -a 256 "$file" "$dest/characterization.txt" "$dest/workspace-tests.txt"
BASH
```

The workspace evidence file contains the direct Cargo output only, not necessarily the terminal's subsequent duplicated summary and evidence directory lines. That is why the script sums its `test result:` lines rather than expecting the `TOTAL` line to be inside the log file.

The current local state may already contain preserved copies; the script will not overwrite differing files.

If the status line has already been updated, inspect its current meaning rather than replacing it blindly.

### Generate a fresh codebundle

The last supplied codebundle is post-M4 and is too old to use as the complete source of M7a.

Before using the generator, inspect the existing script and invocation conventions; do not assume an undocumented output argument.

```bash
cd /Users/mymac/Desktop/K8DNZ
sed -n '1,180p' scripts/make_codebundle.sh
```

Use the supported invocation shown by the actual script. The script was previously used to produce the supplied codebundle.

Verify that the resulting bundle includes `capacity.rs`, `representation.rs`, `sequence.rs`, `descriptor.rs`, `vision_repr.rs`, `vision_bench.rs` and `vision_field_characterization.rs`.

If docs and evidence are excluded by its filter, provide `docs/vision-math-v1.md` and `docs/vision-field-m7a.md` separately or alongside the codebundle.

No Git command is supplied here; the user can commit/push manually if desired.

## 37. Startup checks for the next session

Do not start by recreating P1–M7a.

Review this handoff, the fresh codebundle, updated build plan and any newest terminal evidence.

Use `head`/`tail` or exact source inspection before proposing changes.

A quick local baseline command (user-run):

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
rustc --version
cargo --version
find crates/k8dnz-core/src/vision -type f | sort
find crates/k8dnz-core/tests -name 'vision*' -type f | sort
ls -l crates/k8dnz-cli/src/bin/vision*.rs
ls -l docs/vision*.md
cargo test -p k8dnz-core --test vision_field_characterization
BASH
```

Expected latest isolated result: six passing M7a tests, zero failures.

If the local baseline differs from the verified evidence, investigate before designing the next patch.

If the current source and prior notes differ, prefer the live source and reconcile the notes.

Do not automatically run cargo clean; the last full build already succeeded from a clean environment.

### Targeted regression after a future field research patch

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --lib vision
cargo test -p k8dnz-core --test vision_cycle
cargo test -p k8dnz-core --test vision_field_characterization
cargo test -p k8dnz-cli --test vision_cli
cargo test -p k8dnz-core --test cadence_ticks_stable --test golden_stream
BASH
```

Run the new M7b isolated suite separately once its name and code are established.

### Full workspace evidence procedure

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
proof=$(mktemp -d /tmp/k8dnz-next-workspace.XXXXXX)
cargo test --workspace 2>&1 | tee "$proof/workspace-tests.txt"
awk '/^test result:/ {p+=$4; f+=$6; i+=$8} END {printf "TOTAL passed=%d failed=%d ignored=%d\n",p,f,i}' "$proof/workspace-tests.txt"
echo "Evidence directory: $proof"
BASH
```

The current baseline is 358. A new patch's passing total should account for newly added tests, not arbitrarily assume the count stays constant.

### Reference stream checksum command

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
proof=$(mktemp -d /tmp/k8dnz-reference.XXXXXX)
cargo run -q -p k8dnz-cli --bin vision -- --pairs 16 --seed 0 --raw > "$proof/ref.rgb"
test "$(wc -c < "$proof/ref.rgb" | tr -d '[:space:]')" = 96
expected=e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
actual=$(shasum -a 256 "$proof/ref.rgb" | awk '{print $1}')
test "$actual" = "$expected"
echo "$actual"
echo "Evidence directory: $proof"
BASH
```

### Minimal standalone descriptor regression

This user-run reproduction assumes the existing command syntax described earlier. It builds release binaries and uses fresh directories to prevent overwriting output files.

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
cargo build --release -p k8dnz-cli --bin vision --bin vision_repr
root=$(pwd)
case "${CARGO_TARGET_DIR:-target}" in
    /*) target_dir=${CARGO_TARGET_DIR:-target} ;;
    *) target_dir="$root/${CARGO_TARGET_DIR:-target}" ;;
esac
proof=$(mktemp -d /tmp/k8dnz-standalone.XXXXXX)
mkdir "$proof/encoder" "$proof/decoder"
cp "$target_dir/release/vision" "$proof/encoder/"
cp "$target_dir/release/vision_repr" "$proof/encoder/"
cp "$target_dir/release/vision_repr" "$proof/decoder/"
(cd "$proof/encoder" && ./vision --pairs 16 --seed 0 --raw > source.rgb && ./vision_repr encode-sequence fixed source.rgb sequence.k8s)
printf 'K8DNZ\000\377' > "$proof/encoder/source.bin"
(cd "$proof/encoder" && ./vision_repr encode-timing source.bin timing.k8t)
cp "$proof/encoder/sequence.k8s" "$proof/decoder/"
cp "$proof/encoder/timing.k8t" "$proof/decoder/"
(cd "$proof/decoder" && env -i PATH=/usr/bin:/bin ./vision_repr decode sequence.k8s rebuilt.rgb 96)
(cd "$proof/decoder" && env -i PATH=/usr/bin:/bin ./vision_repr decode timing.k8t rebuilt.bin 7)
cmp "$proof/encoder/source.rgb" "$proof/decoder/rebuilt.rgb"
cmp "$proof/encoder/source.bin" "$proof/decoder/rebuilt.bin"
wc -c "$proof/encoder/source.rgb" "$proof/decoder/sequence.k8s" "$proof/decoder/rebuilt.rgb"
wc -c "$proof/encoder/source.bin" "$proof/decoder/timing.k8t" "$proof/decoder/rebuilt.bin"
shasum -a 256 "$proof/encoder/source.rgb" "$proof/decoder/rebuilt.rgb" "$proof/encoder/source.bin" "$proof/decoder/rebuilt.bin"
echo "Evidence directory: $proof"
BASH
```

The commands assume Cargo's target directory is the default or explicitly provided via CARGO_TARGET_DIR. If local Cargo configuration specifies another target location, inspect cargo metadata or the build output and adapt the path.

This is a proposed rerun script assembled from prior verified commands; do not label it executed unless the user runs it.

## 38. End-of-patch evidence template for future sessions

Use one record per patch:

```text
PATCH_ID=
DATE_LOCAL=
REFERENCE_MODEL=
EXPERIMENTAL_MODEL=
SOURCE_SNAPSHOT=
STATUS=proposed|implemented|verified|rejected
USER_DECISIONS=
PROVISIONAL_ASSUMPTIONS=
NEW_FILES=
CHANGED_FILES=
DEPENDENCY_CHANGES=
MATH_CLAIMS=
PROOF_DOMAINS=
ORACLE_METHOD=
ISOLATED_TESTS_PASSED=
ISOLATED_TESTS_FAILED=
WORKSPACE_PASSED=
WORKSPACE_FAILED=
WORKSPACE_IGNORED=
GOLDEN_HASH=
DESCRIPTOR_BYTES=
RECONSTRUCTED_BYTES=
BYTE_EQUALITY=
TIMING_ENVIRONMENT=
BENCHMARK_METHOD=
EVIDENCE_PATHS=
NEGATIVE_RESULTS=
KNOWN_LIMITATIONS=
NEXT_ACTION=
```

Do not fill a blank with a guessed fact.

When a future test fails, preserve its original log and a separate corrected log.

When a hypothesis fails, document the exact domain in which it failed.

When a new mathematical law is introduced, describe why its extra degrees of freedom are useful and what they cost.

When a field is selected, make the version identifier unambiguous.

When a source bundle is generated, note its date and whether it includes the latest patch.

## 39. Important final direction

The session ended at a clean milestone for good reason.

Do not start M7b by tuning hundreds of field knobs or fitting Genesis.

Start with the exact integer wave mathematics, prove the relationships, independently check the candidate, and decide whether it merits a separate implementation.

Preserve fixed-v1 as a permanent reference. It is the comparison oracle and verified baseline for future research.

The original objective remains to investigate whether the Cadence mechanism can economically describe existing information, not to manufacture impressive ratios on its own output.

---

# Part IX — Archived M1–M4 technical reference from the preceding handoff

The following excerpts preserve the earlier handoff's detailed source contracts, reference trajectories, mathematical derivations, and verification history. They are included for continuity rather than as current next-action instructions.

All references to a future M5, pending capacity work, older file maps, or older test totals are historical. Parts I–VIII override those status statements. The archive is not an installation script; do not overwrite current files with old code or revert the math exports.

The excerpts originate in `Pasted text(7).txt` (December 12 M4 carryover). Original section numbering is retained so references to earlier sections remain intelligible. The title of each excerpt preserves its original number.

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

---

# Part X — Selected original terminal evidence

These are source excerpts, not fresh test executions. Duplicate benchmark-summary printouts are not counted as separate measurements. For full logs, use the source filenames in Part I or the repository evidence copies.

## 40. M6 release benchmark, actual output

Source: `Pasted text(20261213-045247).txt`, actual benchmark run (not the repeated summary).

```text
test vision_m6_benchmark ... M6_BENCHMARK_BEGIN
seed=305419896
repeats=5
arch=x86_64
os=macos
GENERATION recipe=fixed emissions=10000 ticks=2560000
BENCH name=fixed_state_machine operations=10000 repeats=5 median_ns=41255897 min_ns=41225805 max_ns=41572645 ns_per_op=4125
BENCH name=fixed_closed_form operations=10000 repeats=5 median_ns=581701 min_ns=580198 max_ns=679838 ns_per_op=58
COMPARE name=fixed_generation baseline_ns=41255897 mathematical_ns=581701 speedup_x1000=70922
BENCH name=fixed_distant_emissions operations=4096 repeats=5 median_ns=249784 min_ns=249711 max_ns=259660 ns_per_op=60
VERIFY generation=fixed exact=true distant_indices=4096
GENERATION recipe=shifted emissions=10000 ticks=2550000
BENCH name=shifted_state_machine operations=10000 repeats=5 median_ns=41187333 min_ns=41136007 max_ns=41365957 ns_per_op=4118
BENCH name=shifted_closed_form operations=10000 repeats=5 median_ns=583334 min_ns=583042 max_ns=593561 ns_per_op=58
COMPARE name=shifted_generation baseline_ns=41187333 mathematical_ns=583334 speedup_x1000=70606
BENCH name=shifted_distant_emissions operations=4096 repeats=5 median_ns=246310 min_ns=245965 max_ns=261301 ns_per_op=60
VERIFY generation=shifted exact=true distant_indices=4096
BENCH name=fixed_inverse_scan operations=128 repeats=5 median_ns=117620 min_ns=114799 max_ns=179715 ns_per_op=918
BENCH name=fixed_inverse_modular operations=128 repeats=5 median_ns=12350 min_ns=12082 max_ns=15251 ns_per_op=96
COMPARE name=fixed_inverse baseline_ns=117620 mathematical_ns=12350 speedup_x1000=9523
VERIFY inverse=fixed exact=true period=16 queries=128 scanned_candidates=2048 reachable_targets=1 matching_indices=1
BENCH name=shifted_inverse_scan operations=128 repeats=5 median_ns=28891418 min_ns=28850170 max_ns=29409450 ns_per_op=225714
BENCH name=shifted_inverse_modular operations=128 repeats=5 median_ns=28627 min_ns=27750 max_ns=33073 ns_per_op=223
COMPARE name=shifted_inverse baseline_ns=28891418 mathematical_ns=28627 speedup_x1000=1009236
VERIFY inverse=shifted exact=true period=4096 queries=128 scanned_candidates=524288 reachable_targets=128 matching_indices=342
BENCH name=fixed_joint_grid_scan operations=4100 repeats=5 median_ns=383069 min_ns=382870 max_ns=383305 ns_per_op=93
BENCH name=fixed_joint_intersection_grid operations=4100 repeats=5 median_ns=18006 min_ns=17871 max_ns=18270 ns_per_op=4
COMPARE name=fixed_joint_grid baseline_ns=383069 mathematical_ns=18006 speedup_x1000=21274
VERIFY joint=fixed exact_on_grid=true constraints=8 grid_candidates=4100 matching_grid_seeds=3 exact_domain_seed_count=350896 spans=1
BENCH name=shifted_joint_grid_scan operations=4100 repeats=5 median_ns=388786 min_ns=386464 max_ns=460112 ns_per_op=94
BENCH name=shifted_joint_intersection_grid operations=4100 repeats=5 median_ns=26622 min_ns=24309 max_ns=30563 ns_per_op=6
COMPARE name=shifted_joint_grid baseline_ns=388786 mathematical_ns=26622 speedup_x1000=14603
VERIFY joint=shifted exact_on_grid=true constraints=16 grid_candidates=4100 matching_grid_seeds=3 exact_domain_seed_count=475628 spans=1
BENCH name=fixed_sequence_index_build operations=1 repeats=5 median_ns=1354 min_ns=1296 max_ns=1454 ns_per_op=1354
BENCH name=fixed_sequence_unrank operations=4096 repeats=5 median_ns=2841298 min_ns=2454139 max_ns=3006245 ns_per_op=693
BENCH name=fixed_sequence_rank operations=4096 repeats=5 median_ns=276789 min_ns=206449 max_ns=428222 ns_per_op=67
VERIFY sequence=fixed exact=true length=8 selectors=12240 selector_bits=14 queries=4096 boundary_classes=8 logical_base_bytes=32 inline_index_bytes=96
BENCH name=shifted_sequence_index_build operations=1 repeats=5 median_ns=277470 min_ns=243240 max_ns=300745 ns_per_op=277470
BENCH name=shifted_sequence_unrank operations=256 repeats=5 median_ns=52834979 min_ns=37193460 max_ns=99109149 ns_per_op=206386
BENCH name=shifted_sequence_rank operations=256 repeats=5 median_ns=1618001 min_ns=1607569 max_ns=1756888 ns_per_op=6320
VERIFY sequence=shifted exact=true length=2048 selectors=3133440 selector_bits=22 queries=256 boundary_classes=2048 logical_base_bytes=8192 inline_index_bytes=96
BENCH name=fixed_descriptor_encode operations=4096 repeats=5 median_ns=1635920 min_ns=1529108 max_ns=2015601 ns_per_op=399
BENCH name=fixed_descriptor_decode operations=4096 repeats=5 median_ns=227181 min_ns=224828 max_ns=266568 ns_per_op=55
VERIFY descriptor=fixed exact=true source_bytes=24576 descriptor_bytes=15 accounted_bits=120
BENCH name=shifted_descriptor_encode operations=4096 repeats=5 median_ns=1789431 min_ns=1724177 max_ns=1879600 ns_per_op=436
BENCH name=shifted_descriptor_decode operations=4096 repeats=5 median_ns=604233 min_ns=592478 max_ns=745551 ns_per_op=147
VERIFY descriptor=shifted exact=true source_bytes=24576 descriptor_bytes=16 accounted_bits=128
BENCH name=timing_descriptor_encode operations=4096 repeats=5 median_ns=60840 min_ns=60552 max_ns=64859 ns_per_op=14
BENCH name=timing_descriptor_decode operations=4096 repeats=5 median_ns=312290 min_ns=309752 max_ns=453030 ns_per_op=76
VERIFY descriptor=timing exact=true source_bytes=4096 descriptor_bytes=6156 accounted_bits=49248
M6_BENCHMARK_COMPLETE
ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.08s

        1.50 real         1.01 user         0.00 sys
             2244608  maximum resident set size
                   0  average shared memory size
                   0  average unshared data size
                   0  average unshared stack size
                 828  page reclaims
                   0  page faults
                   0  swaps
                   0  block input operations
                   0  block output operations
                   0  messages sent
                   0  messages received
                   0  signals received
                   0  voluntary context switches
                 596  involuntary context switches
          6330301461  instructions retired
          2640297492  cycles elapsed
             1622016  peak memory footprint
```

## 41. M5d standalone output, actual sizes and hashes

Source: `Pasted text(20261213-043446).txt`.

```text
vision_repr: OutputLimitExceeded

DESCRIPTOR HEX
00000000: 4b 38 53 31 00 10 00 00 00 00 00 00 00 00 00     K8S1...........
00000000: 4b 38 54 31 07 00 00 00 00 00 00 00 20 a2 47 27  K8T1........ .G'
00000010: 40 08 03 50 65 44 30                             @..PeD0

EXACT FILE SIZES
      96 /tmp/k8dnz-m5d.yP8MrD/encoder/source.rgb
      15 /tmp/k8dnz-m5d.yP8MrD/decoder/sequence.k8s
      96 /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.rgb
     207 total
       7 /tmp/k8dnz-m5d.yP8MrD/encoder/source.bin
      23 /tmp/k8dnz-m5d.yP8MrD/decoder/timing.k8t
       7 /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.bin
      37 total

RECONSTRUCTION HASHES
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6  /tmp/k8dnz-m5d.yP8MrD/encoder/source.rgb
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6  /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.rgb
07d33db9f36409c99e3e4c048b39cedccd016fa3bdaaf952b030635a89649967  /tmp/k8dnz-m5d.yP8MrD/encoder/source.bin
07d33db9f36409c99e3e4c048b39cedccd016fa3bdaaf952b030635a89649967  /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.bin

M5D STANDALONE RECONSTRUCTION PASSED
Proof directory: /tmp/k8dnz-m5d.yP8MrD
```

## 42. M7a full workspace core vision unit results

Source: `Pasted text(20261213-184043).txt`.

This is the actual core library test block, retained to identify the specific tests and their outcomes. Its 96 successful executions are already included in the total 358.

```text
     Running unittests src/lib.rs (target/debug/deps/k8dnz_core-77c2a26f1f8f9624)

running 96 tests
test signal::rgb_emit::tests::backends_differ_on_some_emission ... ok
test vision::dynamics::tests::vision_clock_overflow_preserves_state ... ok
test vision::dynamics::tests::vision_invalid_recipes_are_rejected ... ok
test vision::dynamics::tests::vision_accepts_both_upper_diameter_orientations ... ok
test vision::dynamics::tests::vision_off_axis_rim_miss_is_terminal ... ok
test vision::dynamics::tests::vision_lower_window_wraps_and_checks_both_points ... ok
test vision::dynamics::tests::vision_shift_both_starts_moves_emission_one_tick_earlier ... ok
test vision::dynamics::tests::vision_shift_only_a_misses_entire_free_period ... ok
test vision::dynamics::tests::vision_reset_preserves_landing_record_and_clock ... ok
test vision::emission::tests::vision_emission_does_not_invent_invalid_colors ... ok
test vision::emission::tests::vision_emission_preserves_dot_identity ... ok
test vision::emission::tests::vision_emission_reference_first_pair ... ok
test vision::field::tests::vision_field_handles_maximum_integer_inputs ... ok
test vision::field::tests::vision_field_height_and_brightness ... ok
test vision::field::tests::vision_field_rejects_invalid_height ... ok
test vision::field::tests::vision_field_six_sector_boundaries ... ok
test vision::field::tests::vision_field_time_period_is_exact ... ok
test vision::field::tests::vision_field_wraps_without_discontinuity_in_phase ... ok
test vision::field::tests::vision_field_opposite_colors_are_complementary ... ok
test vision::math::alignment::tests::vision_alignment_initial_contact_uses_positive_tick ... ok
test vision::math::alignment::tests::vision_alignment_incompatible_contacts ... ok
test vision::math::alignment::tests::vision_alignment_near_maximum_period ... ok
test vision::math::alignment::tests::vision_alignment_rejects_invalid_recipe ... ok
test vision::math::alignment::tests::vision_alignment_reference_recipe ... ok
test vision::math::alignment::tests::vision_alignment_unreachable_individual_contact ... ok
test vision::math::alignment::tests::vision_alignment_stationary_cases ... ok
test vision::math::capacity::tests::vision_capacity_empty_constraints ... ok
test vision::math::capacity::tests::vision_capacity_duplicate_and_period_constraints ... ok
test vision::math::capacity::tests::vision_capacity_non_emitting_and_invalid_recipes ... ok
test vision::math::capacity::tests::vision_capacity_impossible_constraints ... ok
test vision::math::capacity::tests::vision_capacity_large_valid_index ... ok
test vision::math::capacity::tests::vision_capacity_prefix_counts ... ok
test vision::math::capacity::tests::vision_capacity_overflow_after_impossible_target ... ok
test vision::math::capacity::tests::vision_capacity_selection_bits ... ok
test vision::math::capacity::tests::vision_capacity_selected_counts ... ok
test vision::math::capacity::tests::vision_capacity_reference_seed_42 ... ok
test vision::math::capacity::tests::vision_capacity_wrapping_interval ... ok
test vision::math::capacity::tests::vision_capacity_shifted_recipe ... ok
test vision::math::closed_form::tests::vision_closed_form_billionth_emission ... ok
test vision::math::closed_form::tests::vision_closed_form_clock_boundary ... ok
test vision::math::closed_form::tests::vision_closed_form_impossible_alignment ... ok
test vision::math::closed_form::tests::vision_closed_form_long_orbit ... ok
test vision::math::closed_form::tests::vision_closed_form_rejects_invalid_recipe ... ok
test vision::math::closed_form::tests::vision_closed_form_shifted_contact ... ok
test vision::math::closed_form::tests::vision_closed_form_swapped_landing ... ok
test vision::math::closed_form::tests::vision_closed_form_terminal_rim_miss ... ok
test vision::math::descriptor::tests::vision_descriptor_empty_and_wrap ... ok
test vision::math::closed_form::tests::vision_closed_form_reference_trajectory ... ok
test vision::math::descriptor::tests::vision_descriptor_malformed_sequence ... ok
test vision::math::descriptor::tests::vision_descriptor_fixed_sequence ... ok
test vision::math::descriptor::tests::vision_descriptor_malformed_timing ... ok
test vision::math::descriptor::tests::vision_descriptor_output_limits ... ok
test vision::math::alignment::tests::vision_alignment_matches_motion_engine ... ok
test vision::math::descriptor::tests::vision_descriptor_unreachable_sequence ... ok
test vision::math::inverse::tests::vision_inverse_all_rank_boundaries ... ok
test vision::math::inverse::tests::vision_inverse_clock_boundary ... ok
test vision::dynamics::tests::vision_grid16_matches_independent_modular_equations ... ok
test vision::math::inverse::tests::vision_inverse_invalid_pairs ... ok
test vision::math::inverse::tests::vision_inverse_reference_recipe ... ok
test vision::math::capacity::tests::vision_capacity_shifted_boundary_count ... ok
test vision::math::descriptor::tests::vision_descriptor_timing_ledger ... ok
test vision::math::inverse::tests::vision_inverse_shifted_recipe ... ok
test vision::math::inverse::tests::vision_inverse_unreachable_and_non_emitting ... ok
test vision::math::inverse::tests::vision_inverse_wrapping_seed_interval ... ok
test vision::math::period::tests::vision_period_collision_is_not_repetition ... ok
test vision::math::descriptor::tests::vision_descriptor_shifted_sequence ... ok
test vision::math::period::tests::vision_period_integer_boundaries ... ok
test vision::math::period::tests::vision_period_non_emitting_recipes ... ok
test vision::math::period::tests::vision_period_reference_recipe ... ok
test vision::math::period::tests::vision_period_equivalent_cycle_durations ... ok
test vision::math::period::tests::vision_period_seed_and_landing_symmetry ... ok
test vision::math::period::tests::vision_period_repeats_beyond_first_period ... ok
test vision::math::period::tests::vision_period_shifted_recipe_full_alphabet ... ok
test vision::math::representation::tests::vision_representation_all_byte_pairs ... ok
test vision::math::representation::tests::vision_representation_exact_size_accounting ... ok
test vision::math::inverse::tests::vision_inverse_seed_boundaries ... ok
test vision::math::representation::tests::vision_representation_malformed_descriptors ... ok
test vision::math::representation::tests::vision_representation_exact_timing_addresses ... ok
test vision::math::representation::tests::vision_representation_single_byte_shared_seed ... ok
test vision::math::representation::tests::vision_representation_structured_fixtures ... ok
test vision::math::alignment::tests::vision_alignment_exhaustive_grid16 ... ok
test vision::math::period::tests::vision_period_all_power_of_two_periods ... ok
test vision::math::sequence::tests::vision_sequence_empty_prefix ... ok
test vision::math::sequence::tests::vision_sequence_large_prefix_direct_access ... ok
test vision::math::sequence::tests::vision_sequence_non_emitting_and_overflow ... ok
test vision::math::sequence::tests::vision_sequence_prefix_saturation ... ok
test vision::math::sequence::tests::vision_sequence_rejects_unreachable_targets ... ok
test vision::math::sequence::tests::vision_sequence_all_sampled_periods ... ok
test vision::math::sequence::tests::vision_sequence_wrapping_class ... ok
test vision::math::closed_form::tests::vision_closed_form_generalized_grid ... ok
test vision::math::capacity::tests::vision_capacity_reference_boundary_oracle ... ok
test vision::math::representation::tests::vision_representation_all_two_byte_messages ... ok
test vision::math::inverse::tests::vision_inverse_exhaustive_periods ... ok
test vision::math::representation::tests::vision_representation_two_byte_shared_seed_limits ... ok
test vision::math::sequence::tests::vision_sequence_all_reference_selectors ... ok
test vision::math::sequence::tests::vision_sequence_shifted_boundary_oracle ... ok

test result: ok. 96 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.98s
```

## 43. M7a integration results and final summary

Source: same final workspace log.

```text
     Running tests/vision_bench.rs (target/debug/deps/vision_bench-d937fc51ab26e37f)

running 1 test
test vision_m6_benchmark ... ignored, explicit release-mode benchmark

test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/vision_cycle.rs (target/debug/deps/vision_cycle-3a8e3095468e4391)

running 8 tests
test geometry_preserves_exact_fractional_sections ... ok
test equal_local_phases_at_tick_96_do_not_release ... ok
test equal_local_phases_at_tick_32_do_not_release ... ok
test half_turn_seed_swaps_colors_without_changing_timing ... ok
test reference_cycle_matches_every_free_and_climb_position ... ok
test replay_is_exact_and_seed_does_not_change_motion ... ok
test emission_colors_match_independent_surface_samples ... ok
test seventeen_cycles_preserve_motion_and_field_period ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/vision_field_characterization.rs (target/debug/deps/vision_field_characterization-c2c43f9f7399bf15)

running 6 tests
test vision_field_reference_climb_brightness ... ok
test vision_field_height_alias ... ok
test vision_field_antipodal_temporal_symmetry ... ok
test vision_field_phase_time_seed_equivalence ... ok
test vision_field_exact_temporal_coverage ... ok
test vision_field_exact_surface_alphabet ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.62s
WORKSPACE TEST SUMMARY
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 34 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 55 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.41s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 55 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.43s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 34 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.83s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 3.22s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 10.87s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 29.69s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.58s
test result: ok. 96 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.98s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.06s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.13s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.12s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.04s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.62s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
TOTAL passed=358 failed=0 ignored=1

Evidence directory: /tmp/k8dnz-m7a-workspace.ix9D4e
```

---

# Part XI — Handoff integrity and final limitations

## 44. Source snapshot fingerprints

The following hashes are calculated from the actual supplied attachment bytes during handoff preparation. They identify these archived inputs only, not the current live repository or a Git commit. Filenames and whitespace may differ when re-exported through chat.

```text
273306fbb1f7019e75654cfd023e5634c86ff1459b566dcf5034a567e8cf813a  UPDATED_BUILDPLAN.MD
273306fbb1f7019e75654cfd023e5634c86ff1459b566dcf5034a567e8cf813a  UPDATED_BUILDPLAN(2).MD
fa399f4739e2e6ef0cb5995fa775a66c248cd406a55b976e13710a690d39029f  codebundle.md
fa399f4739e2e6ef0cb5995fa775a66c248cd406a55b976e13710a690d39029f  codebundle(2).md
510369110aa5a6803d59c48ebb0c495feed5ea87aaaf84d0177615f27c9adc7a  Pasted text(7).txt
f9933aa97a1eced4fb76ae732cd53cb4f54947bd66cbbed52e1ba1d65d318775  Pasted text(8).txt
a2ce693a9c5ddff77e582cd7ad8f7b2ba658376ba70582a2c2c9a4bc36bc2daf  Pasted text(9).txt
94997daf3215f5eaacdc3b4155c765c59f86a2a5973fb304275998a0f86b5d28  Pasted text(10).txt
c91a511a988a820e4c756dafa7b9a9df0462c6d2e15a25c3c55f677d410793cf  Pasted text(20261213-043446).txt
bcb4dff17886c1bbaee711514d63bfa1ac7574d44cbdd1f94b4c94444bad4786  Pasted text(20261213-045247).txt
f25bbe817dd5e8610a6a2475fb781e393c3ea0146a69861da2dde9e64395e946  Pasted text(20261213-045801).txt
c7e9217da7becb266e75b29b210f546ae4fed6915b79d23f0e69f466a455b354  Pasted text(20261213-184043).txt
```

## 45. Disclosure of handoff preparation decisions

This handoff combines a new current-state narrative, exact mathematical derivations, a proposed M7b candidate study and carefully labeled archival excerpts from the preceding handoff and actual terminal logs.

No new project source code was edited or installed in the user's local repository during preparation of these notes.

No new Rust tests were executed in the preparation environment, which did not expose a Rust/Cargo toolchain. The verified results are those observed in the user's actual terminal outputs.

The M7b candidate equations are deductions and proposals, not an implemented or user-approved model.

The proposed operational scripts were not executed on the user's computer. They should be inspected against the fresh source and environment before use.

The latest full source bundle available here precedes M5. The later file/API descriptions reflect the previously supplied implementations and passing logs, not a fresh byte-for-byte inspection of those later files.

The M7a evidence copy and documentation status update are recommended closeout work and have not been observed as completed.

The latest reported GitHub commit precedes M7a. No new commit or push was performed in preparing this document.

The historical excerpts preserve earlier terminology and measurements. Any obsolete next-action or status statement in those excerpts is superseded by the current main sections.

No Python or Git commands were used to assemble the handoff.

## 46. Final session record

```text
PROJECT=K8DNZ
MODEL=fixed-v1
PUBLISHED_CHECKPOINT=c984b5a
LATEST_LOCAL_MILESTONE=M7a
WORKSPACE_PASSED=358
WORKSPACE_FAILED=0
WORKSPACE_IGNORED=1
M7A_ISOLATED_PASSED=6
M7A_SURFACE_ALPHABET=147072
M7A_UPPER_EMISSION_ALPHABET=1530
M7A_EVIDENCE=/tmp/k8dnz-m7a.XRtOuy
WORKSPACE_EVIDENCE=/tmp/k8dnz-m7a-workspace.ix9D4e
NEXT=M7b mathematical wave characterization
FIXED_V1=preserve unchanged
P4_VISUAL=deferred
GENERAL_COMPRESSION=not demonstrated for new mechanism
LEGACY_EXPERIMENTS=suspended, preserved
```

The next session should begin from this stable reference, review the current source and establish the smallest scientifically useful M7b experiment. Do not lose the important negative results. Do not replace mathematical evidence with visual complexity. Do not confuse a larger alphabet with a smaller description.

**End of carryover.**

### END NOTES - DECEMBER 13 2026 - 13:15 CST

### BEGIN NOTES - DECEMBER 13 2026 - 15:05 CST

# K8DNZ / The Cadence Algorithm — comprehensive carryover through M7d

**Session close:** December 13, 2026, Central time.  
**Latest accepted mathematical checkpoint:** M7d.  
**Next development task:** M7e — canonical indexing of the `wave-a-v1` sequence families.  
**Current language:** Rust.  
**Repository root:** `/Users/mymac/Desktop/K8DNZ`.  
**Audience:** Stevan and the next development session.  
**Document status:** Current handoff followed by explicitly historical technical references and actual test evidence.

This is a continuation document, not a new build plan or an instruction to change code immediately. It preserves the reconstruction, the completed mathematical work, the new experimental field, the exact verified results, the failed attempts and repairs, and the proposed path forward. The live repository remains the authority for source bytes. The user decided to finish this development session after M7d rather than starting another implementation milestone.

**Read Parts 1–10 first.** The appended earlier handoff contains obsolete next-action instructions; it is retained for mathematical and historical continuity only. Nothing in those older sections authorizes restarting M7b, altering the legacy engine, or resuming compression work.

---

## Contents and navigation

| Part | Subject |
|---|---|
| 1 | Immediate status, restart prompt, priorities |
| 2 | Source provenance and operating discipline |
| 3 | Original mechanism, reference model, completed P1–M7a |
| 4 | M7b — exact candidate mathematics and evidence |
| 5 | M7c — experimental public adapter and repair |
| 6 | M7d — full alphabet, multiplicities and temporal distribution |
| 7 | Scientific interpretation, limitations and falsification |
| 8 | M7e — proposed canonical indexing design and tests |
| 9 | M7f–M8 — later experiments and decisions |
| 10 | Evidence preservation, startup checks, closeout |
| Appendix A | Verified M7b and M7c source excerpts from the available bundle |
| Appendix B | Selected original M7b–M7d terminal evidence, including the full histogram |
| Appendix C | Previous 5,193-line M7a handoff, preserved as an archive |

## 1. Immediate status and restart instructions

### 1.1 Executive summary

The current effort is a reconstruction of the original fixed-frustum mechanism, not a continuation of the old ARK compression optimizer.

The reconstruction has deterministic free orbit, exact simultaneous inward contact, a position-preserving transfer, synchronized upward rotation, an exact upper-diameter landing gate, and ordered RGB-pair emissions.

A reference field was implemented first and fully characterized. Its complementarity constraint was found to be a consequence of the chosen color formula, not a requirement of the original account.

Candidate A adds an antipodally antisymmetric spatial hue displacement while retaining a shared surface function, the fixed geometry, the same motion, a four-byte seed, and deterministic integer arithmetic.

Its implementation identifier is `wave-a-v1`. It is experimental. It has not replaced the reference field, the existing motion events, the CLI's default output, the old descriptor formats, or the legacy codec.

M7b established the mathematics with test-only experiments. M7c implemented the separate adapter and verified it against independent formulas and authorized motion. M7d determined exact alphabet and multiplicity properties and accounted for every 32-bit seed through temporal orbit classes.

The last full workspace test run ended with **376 passed, 0 failed, 1 intentionally ignored**. All six relevant source fingerprints checked successfully. M7d's complete temporal histogram was independently checked by the corrected reporting script. Seven M7d evidence files were copied to `docs/vision-evidence-m7d/`.

There are no known outstanding M7d acceptance blockers. Documentation consolidation, a fresh codebundle, and a repository checkpoint are closeout tasks; they are not yet confirmed complete.

### 1.2 Milestone ledger

| Milestone | State at close | Description |
|---|---|---|
| P0 | Historical baseline recorded | Preserve previous implementation and outputs |
| P1 | Verified | Fixed geometry, free orbit, transfer, climb, landing |
| P2 | Verified | Reference surface, emission, reset |
| P3 | Verified | CLI, clean-directory replay, deterministic output |
| P4 | Deferred | Read-only visual review / renderer |
| M1 | Verified | Exact modular simultaneous contact |
| M2 | Verified | Closed-form records and direct emission access |
| M3 | Verified | Sampled field periodicity and symmetry |
| M4 | Verified | Reference pair rank and inverse intervals |
| M5a | Verified | Joint seed constraints and exact capacity |
| M5b | Verified | Reversible timing representation; expansion result |
| M5c | Verified | Reference sequence selector / rank-unrank |
| M5d | Verified | Standalone K8T1 / K8S1 descriptors and CLI |
| M6a / M6a.1 | Verified | Release benchmark and corrected full regression |
| M6b | Verified | Reference mathematical specification and evidence |
| M7a | Verified | Reference field characterization |
| M7b | Verified | Candidate A and antipodal decomposition mathematics |
| M7c | Verified | Separate `wave-a-v1` field adapter |
| M7d | Verified | Exact surface alphabet, seed multiplicities, temporal distribution |
| M7e | Not implemented | Canonical sequence indexing, prefix-capacity API, rank/unrank |
| M7f | Not implemented | Complete inverse queries and joint constraints |
| M7g | Not implemented | Compare alternative field candidates |
| M7h | Not implemented | Consolidated wave-field specification and evidence |
| M8 | Deferred | Independent-data representation / compression research |

The M7e title has been narrowed from the earlier broad period/capacity roadmap because much of that mathematics was completed during M7b and M7d. Do not confuse a verified count with an implemented rank/unrank API. M7h is a proposed consolidation milestone, not a pre-existing production feature.

### 1.3 Exact restart prompt for the next session

> Resume K8DNZ / Cadence Algorithm using the December 13 M7d carryover, updated fixed-frustum plan, latest source bundle and preserved evidence. M7d is complete: 376 workspace tests passed, 0 failed, 1 intentionally ignored. Begin with M7e, canonical sequence indexing for `wave-a-v1`. Confirm the latest source matches the M7c/M7d fingerprints and inspect the current reference SequenceIndex API. Preserve the reference field, dynamics, recipe IDs, CLI and descriptor formats. Build an exact integer-only rank/unrank system for the ordered color-pair sequences of fixed-v1 and shifted-v1, using the 65,536-coordinate lattice, translated quantizer boundaries and same-parity reachability. Verify the existing counts, saturation, bijection, canonical representative convention and actual forward replay. Start with a small test-driven patch, avoid exhaustive 2^32 loops and huge sequence tables, report failures honestly. Use Rust, comment-free Bash, complete paste-ready files with paths, and no Python or Git commands. Keep compression, ARK, ApexTrace, timemap, and alternative field work parked until the indexing gate is complete.

### 1.4 First questions to settle, not ask the user unnecessarily

- Is the newest codebundle generated after the M7c visibility repair and M7d installation?
- Are the actual source files and evidence directories still present?
- Do the protected fingerprints match the accepted state?
- Can the existing recipe ID and closed-form APIs be reused without changing their meanings?
- Should the first M7e patch be test-only, or a separate experimental module with tests? Default to the smallest verifiable patch.
- What exact ordering and canonical representative convention will the new selector use? This is a new engineering choice that must be explicit.
- How will empty prefixes, non-emitting recipes, maximum length and checked clock overflow be treated?

These are implementation decisions. Most can be resolved by examining the source and defining an explicit contract rather than repeatedly requesting user input.

### 1.5 What must not happen at restart

Do not recreate `wave_field.rs` from an old snapshot. Do not re-run the failed M7c integration-only arrangement. Do not treat the M7d reporting error as an unresolved Rust failure. Do not repeat the entire M7b–M7d research effort simply because the historical build plan lists those milestones as future work.

Do not create a new crate, alter the public recipe structure, make recipe fields public to satisfy tests, silently select `wave-a-v1` for the reference engine, or reuse `K8S1` for a new incompatible selector convention.

Do not begin a Genesis optimization campaign. Do not claim a breakthrough in general compression. Do not invent a new field while the current candidate's exact inverse/indexing work remains incomplete.

---

## 2. Source provenance and workflow

### 2.1 Current source inventory

| Source | Role and limitation |
|---|---|
| `VISUAL.jpeg` | Private spatial reference; multiple moments in one illustration |
| `UPDATED_BUILDPLAN(3).MD` / `UPDATED_BUILDPLAN.MD` | December 11 fixed-frustum interpretation; historical implementation order |
| `NOTES3.MD` | Running notes containing older sessions through M7a |
| `Pasted text(20261213-191923).txt` | Previous comprehensive M7a handoff, 5,193 logical lines |
| `codebundle(3).md` | December 13 19:16:47 UTC, 258 files, pre-M7b/M7c |
| `codebundle(4).md` | December 13 19:52:57 UTC, 261 files, M7b and initial M7c sources |
| `Pasted text(20261213-194333).txt` | Actual M7b test and workspace output |
| `Pasted text(20261213-195841).txt` | Actual corrected M7c verification, source hashes, workspace output |
| `Pasted text(20261213-200436).txt` | M7c evidence preservation, M7d install, all four release tests, full histogram and AWK failure |
| `Pasted text(20261213-204509).txt` | Final M7d successful histogram accounting, full regression and evidence preservation |
| `BLUEPRINT.MD`, `README.md`, `NOTES.MD`, `NOTES2.MD`, `TODO2.MD` | Older compression / time experiment history, not active development instructions |

The newest available source bundle predates the M7c test relocation and M7d source installation. The final M7c/M7d terminal logs establish test results and source fingerprints, but do not provide the exact full current source text for the corrected tests or M7d integration file. Obtain a new bundle or inspect the live files before editing those files.

The latest published commit reported in the earlier session was `c984b5a` on `main` (December 12). The current local branch and latest commit after M7d have not been supplied. Do not assert that M7d is committed or pushed, or infer the present branch from the original branch plan.

### 2.2 Source priority

1. User's latest explicit description/correction of the mechanism.
2. User's current project decisions and constraints.
3. Live source tree, actual terminal evidence and protected fingerprints.
4. December 11 fixed-frustum plan, where not superseded.
5. Verified mathematical derivations and recorded test evidence.
6. This handoff's proposed future design, subject to review.
7. Historical notes and README.

The earlier material records real work but also provisional hypotheses and superseded priorities. Retain it; do not let it override the current scope.

### 2.3 Working conventions

- User works in VS Code and macOS Terminal on an Intel 2019 MacBook Pro.
- Local root `/Users/mymac/Desktop/K8DNZ`.
- Rust only for implementation. No Python.
- Bash scripts for Terminal, no comments within paste-ready Bash blocks.
- Use a subshell `( ... )` with `set -e` and `set -o pipefail` rather than modifying the interactive Zsh session.
- Label exactly where a block goes: Terminal or named source file.
- Provide complete paste-ready source files with repository-relative paths when coding.
- Guard against overwriting files, back up intended edits, stop on unexpected hashes.
- Unset `UPDATE_GOLDENS` for every verification.
- Use rustfmt only on changed/new Rust files; avoid workspace-wide churn.
- Preserve legacy behavior, fixtures, golden hashes and data formats.
- No Git commands unless Stevan explicitly requests them. The user handles commits and publication.
- No new dependencies for straightforward modular integer mathematics.
- No floating-point arithmetic, pi, radians, wall time or random lookup in the core.
- No unbounded search or silent arithmetic wrap outside the specified modular domains.
- Use checked clock and size arithmetic; validate output length and allocation limits.
- Preserve identity A then C, not left/right sorting.
- Do not silently widen alignment gates, add ticks or move dots to rescue a failed landing.
- Report the tests that actually ran, the test counts and whether the source was genuinely verified.

### 2.4 Important failure lessons

M6 initially had a doctest failure from indented mathematical prose in `capacity.rs`; the formula was changed to inline code, and a clean full regression followed. See the archived M6 record.

M7a initially had Bash wrapper text pasted into a Rust file. The repair separated Terminal instructions from Rust contents. The resulting six tests passed. Avoid ambiguous mixed instructions.

M7c initially put private-recipe mutation tests in an external integration test. `VisionRecipe` fields such as `a0`, `v_a`, and `v_l` are not publicly mutable. The correction moved two tests into an internal vision child module. Do not weaken privacy merely to make tests compile.

M7d's four Rust tests passed on the first recorded release run. An AWK multiline conditional failed afterward on macOS. A separate corrected reporting script verified the histogram and completed the regression and preservation. Do not confuse a reporting failure with a mathematical failure.

Cargo's `--nocapture` can put the first output marker on the same line as `test name ...`. When parsing a particular marker, either tolerate a harness prefix or verify that all required lines were captured; anchored patterns are safe for the subsequent M7d histogram rows because the first output line is the orbit-class summary.

---

## 3. Reference model and prior completed work

### 3.1 The original account, kept separate from the engineering model

The user's personal account describes A and C moving around equal-circumference rings, B as the small rim of a stationary upright truncated cone, opposite free-orbit directions and different rates, simultaneous alignment, tandem ascent on opposite sides, changing surface colors and an ordered pair of local colors at the top. The user recalls timing as significant: a timing error could change a pair or prevent an emission. A steady high-pitched hum and a black background are part of the description. Their mathematical roles are not established.

The user's account is respected as the inspiration for the project; the tests establish properties of the implemented mathematical model, not the origin or interpretation of the experience.

The following are engineering assumptions: tangency and exact contact positions; chosen radii and height; initial phases and velocity values; 128-step climb; shared rotation direction and pitch; discrete clock; explicit reset; six-ramp palette; field formula and seed encoding. Candidate A is an additional modeling assumption. No proof of uniqueness or physical mechanism is claimed.

### 3.2 Fixed geometry and notation

Use Q = 2^32, H = Q/2 and U = Q/256.

`Turn32(pub u32)` represents one turn modulo Q. Mathematical Q itself needs a wider integer.

All three lower circles have radius r = 128, centers A = (-2r,0), B = (0,0), C = (+2r,0). Upper radius R = 256, full height Z = 640. These dimensions are illustrative and fixed, not growing with time.

For completed climb steps j out of N = 128:

```text
radius(j) = r + (R-r)*j/N = 128+j
height(j) = Z*j/N = 5*j
```

Transfer changes the coordinate origin, not the physical positions. A's inward point is x=-r and C's inward point is x=+r.

Free phases at local tick n:

```text
A(n) = H + 5U*n mod Q
C(n) = 0 - 7U*n mod Q
```

Both must reach their inward contact simultaneously: A=0, C=H. The reduced equations are 5n=128 mod256 and 7n=128 mod256. First positive solution n=128. Equal local phase at ticks32 and96 does not authorize entry. The initial outward configuration is not inward contact.

Upon transfer: A becomes H, C becomes 0 in B's local angular coordinates, j=0. No additional tick.

Climb phase A(j)=H+3U*j modQ. C(j)=A(j)+H modQ. Both share j. At j=128, A=0 and C=H. Upper gate accepts either exact diameter orientation; a tilted arrival is terminal RimMiss, not emission. The generic angular criterion is N*v_l=0 modH.

The reference cycle is 256 ticks. The shifted diagnostic starts both free phases one tick ahead and emits at tick255; its repeated cycle duration is255. Only advancing A causes incompatible simultaneous contact equations.

### 3.3 Reference field

```text
height_shift = floor(Q*j/(4*N))
time_shift   = (tick mod4096)*5*(Q/4096)
hue          = (p + height_shift + time_shift + seed) mod Q
b            = 128 + floor(127*j/N)
sector       = floor(6*hue/Q)
fraction     = (6*hue) mod Q
up           = floor(b*fraction/Q)
down         = b-up
```

The RGB sector law:

| Sector | RGB |
|---|---|
| 0 | (b,up,0) |
| 1 | (down,b,0) |
| 2 | (0,b,up) |
| 3 | (0,down,b) |
| 4 | (up,0,b) |
| 5 | (b,0,down) |

At full height b=255, K=6*255=1530 colors. The rank is floor(K*hue/Q). Opposite reference colors sum to b in each channel; therefore the second color is determined by the first. This constraint is not intrinsic to the motion.

Raw field time period 4096 ticks. Sampled period is 4096/gcd(4096,T) for these recipes (with observable exactness established for the reference and Candidate A). Fixed T=256 yields16. Shifted T=255 yields4096. A one-tick change alters modular sampling coverage, not the physical size of the frustum.

### 3.4 Baseline vectors

| Recipe / observation | Value |
|---|---|
| fixed-v1, seed0, first transfer | tick128 |
| fixed-v1, seed0, first emission | tick256 |
| fixed-v1, seed0, first pair | `00A0FF FF5F00` |
| second pair | `FF00C0 00FF3F` |
| third pair | `E0FF00 1F00FF` |
| fourth pair | `00FFFF FF0000` |
| shifted-v1 first reference pair | tick255, `00A2FF FF5D00` |
| reference 16 pairs | 96 bytes |
| reference 16-pair SHA-256 | `e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6` |

### 3.5 Core and CLI interfaces verified in the available source

```rust
use std::num::NonZeroU64;
use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::signal::token::{Rgb, RgbPairToken};
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::wave_field;
```

`RecipeId::FixedV1.recipe()` and `RecipeId::ShiftedV1.recipe()` return the corresponding existing mechanical/reference recipes. They are not field identifiers. `RecipeId` is publicly accessible from `vision::math::descriptor` in the snapshot and the M7d tests compiled successfully with that path.

`ClosedForm::new(recipe, seed) -> Result<ClosedForm, VisionError>`.

`ClosedForm::cycle_ticks(&self) -> Option<u64>` returns None if no authorized emission can occur.

`ClosedForm::record_at(&self, tick: u64) -> Result<TickRecord, VisionError>`.

`ClosedForm::emission_at(&self, index: NonZeroU64) -> Result<Option<TickRecord>, VisionError>` is one-based and checks clock overflow.

`VisionMachine::new(recipe, seed) -> Result<...>` and `step() -> Result<TickRecord, VisionError>` provide the independent sequential path. Its reference emission bytes stay unchanged.

`TickRecord` carries tick, cycle, stage, a, c, climb_step, total_climb_steps and event. `Stage::Free` / `Stage::Climb`. `MotionEvent::Initial`, `Advance`, `Transfer { incoming_a, incoming_c }`, `Emit { pair }`, `RimMiss`. The event's pair can be read independently of sampling a candidate field.

`RgbPairToken { a, c }` stores dot identities in order; `to_bytes()` gives six bytes. `Rgb::new(r,g,b)` constructs a color.

For M7e, use the existing closed-form path to obtain real emission records and `wave_field::sample_landing` to obtain experimental colors. Do not assume that `MotionEvent::Emit.pair` is a Candidate A pair; it is the reference pair.

### 3.6 Completed mathematics M1–M6

M1 solves each linear congruence via gcd reduction and modular inversion, combines compatible congruences, finds first positive contact and proves non-contact cases. M2 calculates the state directly at a tick or emission index without stepping through intervening ticks. M3 analyzes periods and symmetries. M4 derives exact rank-to-hue intervals and inverse seed/emission constraints.

M5a counts joint seed intersections and sequence capacity without assuming independent emissions. M5b demonstrates exact arbitrary-byte timing representation but not competitive compression. M5c provides the reference one-dimensional sequence rank/unrank. M5d packages K8T1 and K8S1 with strict lengths, padding and bounded output. M6 benchmarks the reference system, fixes a doctest-only error and preserves the reference spec and evidence.

Relevant source paths under `crates/k8dnz-core/src/vision/math/`:

```text
alignment.rs
capacity.rs
closed_form.rs
descriptor.rs
inverse.rs
mod.rs
period.rs
representation.rs
sequence.rs
```

Reference CLI files `crates/k8dnz-cli/src/bin/vision.rs` and `vision_repr.rs`.

Reference document `docs/vision-math-v1.md` and evidence `docs/vision-evidence-v1/`.

The full technical details, exact APIs, benchmark values and descriptor accounting appear in Appendix C. Do not remove them from the handoff when adding new mathematics.

### 3.7 M7a result

Six new characterization tests, isolated pass and 358 passing workspace executions. The reference surface has 128 brightness levels and 147,072 distinct individual RGB values across height. The reference antipodal pair family has the same count across height because the pair is determined by the first color. At the top there are only 1,530 pairs.

The 147,072 count is the sum of 6b for integer b from128 through255. It is not a count of arbitrary two-color combinations. Phase/time/seed equivalence, boundaries, symmetries, height aliases and coverage were verified. See Appendix C for the full test metrics.

Reference full-sequence families: fixed12,240; shifted3,133,440. Their limits motivated the new field.

The M7a document `docs/vision-field-m7a.md` reportedly retained a pending-regression status even after the passing run. Verify and update during documentation consolidation, not as an unreviewed code change.

---

## 4. M7b — candidate field mathematics

### 4.1 Research motivation

We want greater ordered-pair expressivity without violating one shared frustum surface or making A and C independent output generators.

A purely common-mode field shift retains the reference complementarity. To break that mathematical constraint while preserving the opposite positions, add a spatially antisymmetric component.

For a half-turn H, an even spatial component E satisfies E(p+H)=E(p). An odd component O satisfies O(p+H)=-O(p). These describe antipodal symmetry, not necessarily parity of a time index.

The field remains a function of p,j,N,tick,seed only. It must not depend on dot identity, target bytes or an output history buffer.

### 4.2 Integer decomposition

For channel values a,c within [0,b], define E2=a+c and O2=a-c. The exact integer admissibility conditions are:

```text
0 <= E2 <= 2*b
abs(O2) <= min(E2, 2*b-E2)
E2 mod2 = O2 mod2
```

Then a=(E2+O2)/2 and c=(E2-O2)/2. The parity rule makes both reconstructions integers. This is a useful future Candidate C approach but is not the implemented wave-a field. M7b tested the equivalence over small brightness domains exhaustively.

### 4.3 Candidate A triangular displacement

Let Q=2^32, H=Q/2, L=2^16, K=1530.

```text
tri(p) = H - 2*min(p,Q-p),   p in [0,Q)
tri(0)=H
tri(Q/4)=0
tri(H)=-H
tri(3Q/4)=0
tri(Q-1)=H-2
```

For all p, tri(p+H modQ)=-tri(p). Even harmonic multiplication preserves antipodal sign; odd harmonics flip it.

Split the 32-bit seed into upper and lower 16-bit words:

```text
u_idx = seed >> 16
v_signed = signed_i16(seed & 0xffff)
u = u_idx * L
v = v_signed * L
displacement(p,v) = trunc_toward_zero(v*tri(p)/H)
effective_seed = (u + displacement(p,v)) mod Q
```

The signed product is widened to i128 before division. Truncation toward zero is deliberate; it preserves exact odd symmetry for negative products. Do not replace it with a floor division without revisiting the proofs and vectors.

The actual RGB comes from the reference palette, height and time law evaluated at this effective seed. Zero differential matches the reference for seeds whose low word is zero. It does not claim that Candidate A's arbitrary 32-bit seed is interpreted like the reference seed.

The range of v is [-H,H-L]; the lattice step is L. Common u ranges [0,Q-L]. The arithmetic mod Q is Euclidean for signed offsets.

### 4.4 Landing lattice reduction

At the ordinary orientation A=0,C=H and full height, tri values are +H and -H, so the displacement is exactly +v and -v. Define v_idx as the lower word interpreted modulo L, not as a signed value for the reduced lattice.

```text
L = 65,536
K = 1,530
alpha(t) = (L/4 + 80*(t mod4096)) mod L
x = (alpha(t) + u_idx + v_idx) mod L
y = (alpha(t) + u_idx - v_idx + L/2) mod L
rank_A = floor(K*x/L)
rank_C = floor(K*y/L)
```

The 80 comes from 5*(Q/4096)/L. Height contributes L/4. At the swapped orientation A=H,C=0, swap the ordinary orientation's coordinates and colors by identity. Do not apply the unswapped formulas to a swapped recipe without making this explicit.

All raw top hues are on the L-coordinate lattice. Intermediate height / phase samples need not be on it. The top-lattice kernel does not imply equality of the entire surface field.

### 4.5 Exact reachability and seed kernel

The affine map from (u_idx,v_idx) to (x,y) has linear matrix [[1,1],[1,-1]] over Z/LZ. The determinant is -2 and is not invertible modulo even L.

Its kernel is exactly:

```text
(0,0)
(L/2,L/2)
```

Proof: a kernel pair obeys du+dv=0 and du-dv=0, hence 2du=0 modL. The only residues are0 and L/2; dv=-du gives the same two kernel pairs.

The image is exactly the equal-parity pairs x mod2 = y mod2, because their sum/difference equations admit halves when the parity agrees and alpha and L/2 are even. The affine offset does not change this condition.

Every equal-parity pair has exactly two original seeds. An unequal-parity pair has none. The image contains L^2/2 = 2,147,483,648 raw ordered top coordinates. This is the eventual shifted full-sequence capacity, after enough samples distinguish all raw coordinates.

The alias seed can be formed by XOR with `0x80008000`. This identity applies to the top landing stream, not necessarily intermediate surface colors or arbitrary positions.

### 4.6 Quantizer intervals and constructive inverse

For rank k in [0,K), use the half-open integer interval:

```text
lo(k) = ceil(k*L/K)
hi(k) = ceil((k+1)*L/K)
I_k = [lo(k),hi(k))
```

The 1,530 intervals partition the lattice exactly. 254 have width42, 1,276 have width43. Every interval includes both parities.

For arbitrary desired ordered ranks k_a,k_c, take an even x from I_ka and even y from I_kc. Then solve:

```text
c0 = (x+y-L/2)/2
v0 = (x-y+L/2)/2
u_idx = (c0-alpha(t)) mod L
v_idx = v0 mod L
seed = (u_idx <<16) | v_idx
```

All halves are exact integers; signed intermediates are allowed. The two seed solutions differ by the kernel. Forward-check the witness through the actual public field at a real landing.

Since every rank interval contains an even coordinate, every ordered rank combination has a witness. The pointwise upper-rim alphabet is K^2 = 2,340,900. This is an exact 1,530-fold increase relative to the reference alphabet, not a 1,530-fold increase in information bits.

### 4.7 Sequence capacity theorem

For a fixed emitting recipe of duration T and a shared seed, each coordinate advances by `d = (80*T) mod L` per authorized emission. At the first landing, take x1,y1 as above. Then at emission index i>=1:

```text
x_i = (x1 + (i-1)*d) mod L
y_i = (y1 + (i-1)*d) mod L
```

A coordinate's length-n rank sequence changes only at translated quantizer boundaries. In the M7b experiment the base coordinate was defined before the first time advance, hence translated boundaries were `lo(k)-80*T*i modL` for i=1..n. In proposed M7e, using first-landing coordinates permits i=0..n-1. They differ by a global even shift; capacities agree. Selector values need not agree if their conventions differ.

Take the union of all distinct translated starts on the circular lattice. Consecutive starts partition the circle into intervals. Since each rank interval is shorter than a half-circle, intersections of translated rank intervals that share a point are connected on the circle. A direct way to verify this: cut at a point outside the first required arc, and use its short length to show every other compatible short arc intersects it in a single interval. Thus a given rank vector cannot occupy multiple disconnected intervals. Distinct partition intervals have distinct observable rank vectors.

Let m be the number of intervals, e the number of even-only intervals and o odd-only. Every width>=2 interval contains both parities; a singleton has exactly one. Two coordinate classes are jointly reachable unless one is even-only and the other odd-only. The exact ordered sequence family count is:

```text
S(n) = m*m - 2*e*o
```

Use u64 or wider for counts and products: m^2 can be 2^32 even though the final count fits 31 bits of indexing at full shifted saturation. The prefix0 case is separately defined as one empty sequence.

### 4.8 Verified prefix family sizes

| Prefix emissions | Fixed T256 | Shifted T255 |
|---:|---:|---:|
| 1 | 2,340,900 | 2,340,900 |
| 2 | 9,363,600 | 9,363,600 |
| 4 | 37,454,400 | 37,454,400 |
| 8 | 149,817,600 | 139,420,800 |
| 16 | 149,817,600 | 505,699,200 |
| 32 | 149,817,600 | 1,835,954,468 |
| 64 | 149,817,600 | 2,146,875,248 |
| 66 | 149,817,600 | 2,147,483,648 |

Fixed saturation first at8 emissions (m=12,240, no incompatible singletons in the saturated partition). Shifted saturation first at66 (m=L, e=o=L/2). Prefix counts after saturation remain constant. The first-landing-coordinate construction should reproduce these results exactly; M7e must test it rather than merely assume it.

The fixed full family is 12,240 times the reference fixed family. The shifted full family is about685.34 times the reference shifted family. The maximum selection widths are28 and31 bits respectively. These bits encode an index given the recipe, length and field conventions; they are not standalone descriptor sizes.

### 4.9 Periods and per-seed diversity

Raw time period 4096 ticks. The advance `d` is20,480 for T256, whose gcd with L is4096. The sampled orbit length is16. For T255, d=20,400, gcd16, and orbit length4096. Multiplication by the reduced odd step permutes each residue class. Fixed per-seed diversity is16. Shifted per-seed diversity ranges1530..3060 and is fully determined by the two relative boundary patterns, characterized in M7d.

Observable period and diversity are different. A 4096-emission period does not mean all 4096 pairs are distinct. A repeated pair at two indices does not establish a shorter period. The full time pattern, not merely a set of outputs, defines a sequence equivalence class.

### 4.10 M7b test and evidence record

New test-only source: `crates/k8dnz-core/tests/vision_field_wave_math.rs`.

Seven tests:

- `vision_m7b_triangle_symmetry`
- `vision_m7b_integer_decomposition`
- `vision_m7b_reference_and_negative_controls`
- `vision_m7b_reduced_lattice_kernel`
- `vision_m7b_full_rank_pair_witnesses`
- `vision_m7b_authorized_timing_and_periods`
- `vision_m7b_exact_sequence_capacity`

Actual release test result: 7 passed, 0 failed, 0 ignored; 0.15s. Full workspace: 365 passed, 0 failed, 1 ignored. Original evidence `/tmp/k8dnz-m7b.p8vT0Q`. Preserved evidence `docs/vision-evidence-m7b/` with `m7b-tests.txt`, `workspace-tests.txt`, `source-sha256.txt` (reported earlier). Hash:

```text
eb55038b32b4f145bcec7a6c53a8ef116caff44b8cdb4a8cceff01441ac8282d  crates/k8dnz-core/tests/vision_field_wave_math.rs
```

This source was subsequently rechecked during M7c and M7d. No production field change was needed to verify M7b.

---

## 5. M7c — separate experimental adapter

### 5.1 Design decision and public contract

Production module `crates/k8dnz-core/src/vision/wave_field.rs`. Identifier `FIELD_ID = "wave-a-v1"`. Registered with `pub mod wave_field;` in `vision/mod.rs`.

Public functions:

```rust
pub fn color_at(phase: Turn32, j: u32, n: u32, tick: u64, seed: u32) -> Option<Rgb>;
pub fn sample_landing(record: &TickRecord, seed: u32) -> Option<RgbPairToken>;
```

The first samples any valid surface coordinate; the second only resamples a structurally authorized landing. Neither advances time nor changes geometry. The adapter reuses the reference `field::color_at` and applies only the effective-seed transformation.

`sample_landing` must reject records without `MotionEvent::Emit`, non-Climb stage, tick/cycle0, zero climb steps, incomplete climb, non-diameter A, or non-antipodal C. It evaluates both positions at the same absolute tick and returns A then C. It does not use the embedded reference RGB to manufacture the experimental result.

This is not cryptographic authentication of a TickRecord. Its public inputs can be constructed by callers; structural checks are not a proof that a caller-generated record actually occurred under a particular recipe. In indexing/inverse research use records derived from the verified sequential or closed-form machine. Preserve this distinction.

No CLI flag selects the experimental field yet. No wave descriptor format has been shipped. The default reference event output and K8S1/K8T1 are unaffected.

### 5.2 Initial compile problem and repair

Two tests attempted to mutate private recipe fields from an integration test crate. Rust rejected visibility of fields such as `a0`, `v_a`, and `v_l`. The solution was a test-only relocation rather than public exposure of internal recipe fields.

Current arrangement:

```text
crates/k8dnz-core/src/vision/mod.rs
crates/k8dnz-core/src/vision/wave_field.rs
crates/k8dnz-core/src/vision/wave_field_tests.rs
crates/k8dnz-core/tests/vision_wave_field.rs
```

The module registration also includes `#[cfg(test)] mod wave_field_tests;`.

Internal tests (2):

- `vision_m7c_golden_pairs_and_orientation`
- `vision_m7c_rejects_missed_and_invalid_landings`

External integration tests (5):

- `vision_m7c_independent_surface_oracle`
- `vision_m7c_zero_differential_matches_reference`
- `vision_m7c_sequential_and_direct_agree`
- `vision_m7c_kernel_and_temporal_period`
- `vision_m7c_full_alphabet_through_public_api`

Backup during repair: `/tmp/k8dnz-m7c-repair.f8vTtP`.

The production adapter, reference field, dynamics, emission, recipe and M7b test source all passed integrity checks during the repair. Only test placement and module registration needed correction. The available codebundle predates the correction, so use the new source bundle, not its old integration test contents, for future changes.

### 5.3 Verified outputs and controls

Seed0 at tick256: `[00,a0,ff,ff,5f,00]`, matching the reference.

Seed `0x00004000` at tick256: `[df,00,ff,df,00,ff]`, an identical-color pair. This explicitly disproves the old complementarity restriction for Candidate A. Both dots still occupy opposite physical locations.

Swapped mechanical landing orientation preserves A/C identity and swaps the corresponding surface samples. A missed gate remains a miss. Invalid records produce None.

Public API witness count:2,340,900. Independent surface oracle checks:123,360. Sequential and direct motion comparisons were run under both recipes. The authorized-emission test reported three emissions for each cycle length.

Release internal2 pass, external5 pass (0.08s), M7b regression7 pass (0.15s). Workspace372 pass,0 fail,1 ignored.

### 5.4 Accepted M7c fingerprints

```text
34ffe4f55c493fb4217f8d4f75522674b00819ee46a71d0ffa93008323cdf691  crates/k8dnz-core/src/vision/mod.rs
c27c975737447deb27113ad0dd27f846d6706287ac6d3b6418f1d682597383e0  crates/k8dnz-core/src/vision/wave_field.rs
815e45e6d8249939fbd101cdb9d1e3145a2a3ab015e0ac691ad075b9f6fcae71  crates/k8dnz-core/src/vision/wave_field_tests.rs
8a97d078f69cac0c41d6809fd84ac8ef54e1b5799e29eebdb265c00fcd490073  crates/k8dnz-core/tests/vision_wave_field.rs
eb55038b32b4f145bcec7a6c53a8ef116caff44b8cdb4a8cceff01441ac8282d  crates/k8dnz-core/tests/vision_field_wave_math.rs
```

Original evidence directory `/tmp/k8dnz-m7c-verified.T76fSV`.

Confirmed preservation to `docs/vision-evidence-m7c/`:

```text
internal-tests.txt
integration-tests.txt
m7b-regression.txt
workspace-tests.txt
workspace-totals.txt
source-sha256.txt
```

The M7d installation and final verification checked all five hashes successfully. Do not alter these files unless a future intentional versioned patch requires it. A new module registration will necessarily change `mod.rs`; preserve the old fingerprint evidence and explicitly document the allowed delta rather than overwriting historical hashes.

---

## 6. M7d — complete alphabet and temporal distribution

### 6.1 Patch scope

New test file only: `crates/k8dnz-core/tests/vision_wave_alphabet.rs`, 397 lines after rustfmt. No production source change or new dependency.

Four tests:

- `vision_m7d_exact_surface_alphabet`
- `vision_m7d_exact_pointwise_seed_multiplicity`
- `vision_m7d_complete_shifted_temporal_distribution`
- `vision_m7d_actual_emissions_match_temporal_prediction`

Source SHA-256:

```text
dae54901c2d5b53a25579fedeacbe67ddc3362c615bcf99a3507659717b932b5  crates/k8dnz-core/tests/vision_wave_alphabet.rs
```

The full exact current file was not included in the last codebundle. Its installation, line count, hash, passing tests and results were provided in the actual terminal output. Read the real file before reusing implementation details. The equations and helper designs below describe the prior patch, not a replacement source file.

### 6.2 Surface alphabet

For a fixed coordinate/height/tick and fixed lower word, the high seed word shifts the hue across a uniformly spaced lattice of 65,536 samples. All 6b palette bins are reachable because each is much wider than that spacing. The arbitrary phase offset merely translates the sample lattice. The M7d experiment swept all 65,536 common values at each of 129 height steps, using phase `0x12345678`, tick257, lower word `0x9abc`.

Sample count =129*65,536 = 8,454,144. There are128 distinct brightness levels because the 129 climb states include one brightness alias. Every level has6b colors. The total distinct RGB values across heights is147,072. Brightness separates the levels because max channel=b.

The field therefore increases ordered-pair diversity without increasing the individual surface palette. It changes the relation between the two local samples.

The test decoded each RGB to a canonical rank at that brightness, with exact sector corner ownership. Each interval includes its lower hue boundary and excludes its upper one. Invalid RGB should not be silently mapped to a valid rank.

### 6.3 Exact top-rim seed multiplicity

For rank interval I_k, let E_k be its even coordinate count and O_k its odd count.

Each reachable raw coordinate pair has two original seeds. For ordered ranks a,c:

```text
N(a,c) = 2*(E_a*E_c + O_a*O_c)
```

Width42 implies E=O=21. Width43 implies (E,O)=(22,21) or (21,22). The rank intervals cover all 65,536 coordinates and each parity count totals32,768. Thus 638 width43 intervals favor even and638 favor odd.

For two width42 intervals multiplicity=2*(21*21+21*21)=1764.

For one width42 and one width43 interval multiplicity=2*(21*22+21*21)=1806.

For two width43 intervals favoring opposite parities multiplicity=2*(22*21+21*22)=1848.

For two width43 intervals favoring the same parity multiplicity=2*(22*22+21*21)=1850.

Exact histogram:

| Seeds per ordered pair | Number of ordered pairs | Calculation |
|---:|---:|---|
| 1,764 | 64,516 | 254^2 |
| 1,806 | 648,208 | 2*254*1276 |
| 1,848 | 814,088 | 2*638^2 |
| 1,850 | 814,088 | 2*638^2 |

All2,340,900 pairs are included. Weighted seed total is2^32. No unrepresented pair occurs at a fixed authorized ordinary landing. The same histogram was checked for tick255, tick256 and u64::MAX. The last is a **surface evaluation at a large tick**, not a claim that either mechanical recipe authorizes an emission at u64::MAX.

Uniform seeds induce a nearly uniform but not perfectly uniform distribution over the pair alphabet. Multiplicity varies from1764 to1850. Do not confuse this pointwise distribution with temporal diversity for one seed.

### 6.4 Shifted temporal orbit classes

For T255, d=20400, gcd(d,L)=16. The orbit of x under repeated advance comprises all x with the same residue modulo16. Write:

```text
x = r + 16*i
y = s + 16*j
r,s in [0,16)
i,j in Z/4096Z
r mod2 = s mod2
relative displacement D = (j-i) mod4096
```

The two coordinates advance by the same reduced step, 1275, which is odd and invertible modulo4096. Consequently D is invariant. The pair orbit is determined by (r,s,D), independent of the starting position along it.

There are 16*8=128 ordered residue pairs of matching parity, and4096 displacements. Total orbit classes=524,288. Each has4096 raw coordinate pairs and each coordinate pair has two seeds, so each class represents8192 original seeds. This exactly accounts for 4,294,967,296 seeds.

Do not confuse these orbit classes with canonical full-sequence classes. Rotations of a temporal orbit generally produce different sequences when the first emission is fixed. M7e indexes the latter, not the former.

### 6.5 Boundary bitsets and exact distinct-pair count

For each residue r, order its 4096 coordinates by increasing i. The chronological step is a permutation of that order; diversity is invariant under permutation. Define a circular boundary bitset B_r marking positions where the color rank changes relative to the previous coordinate in this order.

Each B_r has1530 set bits: all color ranks occur, each in one short interval in that circular order.

For a pair of residue classes with relative displacement D, align the C boundary pattern to A. The joint color pair changes whenever at least one boundary is encountered. The union boundary count equals the number of distinct ordered pairs because intersections of the short circular rank arcs are connected, and hence no pair label recurs in disconnected pieces in the sorted circular ordering.

```text
Diversity(r,s,D) = popcount(B_r OR shifted(B_s,D))
                 = 3060 - popcount(B_r AND shifted(B_s,D))
```

The exact implementation used arrays of64 u64 words per residue (4096 bits each) and circular word/bit shifts. It handled bit_offset=0 separately to avoid shifting a u64 by64. For each matching-parity residue pair and displacement, count the union. This reduces the complete 32-bit seed census to524,288 cheap bitset comparisons, not billions of individual seed trajectories.

This is a finite exact enumeration of an analytically reduced domain. It is not yet a symbolic derivation of every intermediate histogram bin frequency. That distinction matters if preparing a mathematical paper; a closed-form histogram proof can be pursued later if useful.

### 6.6 Complete verified histogram

The distribution consists of exactly766 possible distinct-pair counts, all even:

```text
N_classes(1530) = 256
N_classes(d)    = 512, d=1532,1534,...,3058
N_classes(3060) = 132864
```

Every orbit class represents8192 seeds. Therefore:

```text
N_seeds(1530) = 2,097,152
N_seeds(d)    = 4,194,304 for every intermediate even count
N_seeds(3060) = 1,088,421,888
```

There are764 intermediate bins. 256 + 764*512 + 132864 = 524288.

Weighted sum over orbit classes =1,304,686,080.

Mean diversity for a uniformly selected seed =1,304,686,080/524,288 = 2488.4912109375.

Maximum-diversity fraction =132864/524288 = 25.341796875%.

Minimum-diversity fraction =256/524288 = 0.048828125%.

Each intermediate bin fraction =512/524288 = 0.09765625%.

The even counts are consistent with the exact half-period symmetry: shifting the sorted orbit by2048 indices shifts both hues by half a turn, and transforms each full-brightness RGB to its complement. Boundary bits repeat after2048, so their unions have even cardinality. This does not restore pair complementarity between A and C at one instant.

The histogram is orderly because the field and the seed map are arithmetic structures, not because the seeds are independent random streams. The observed distribution is exact for this specified field, palette, lattice and two recipe durations, not for every possible Cadence field.

### 6.7 Direct public emission verification

M7d also generated real authorized landing records through `ClosedForm` for71 seeds, both recipes, and complete sampled periods.

The seed list starts with `00000000`, `00000001`, `00004000`, `00008000`, `12345678`, `80008000`, `ffffffff`, followed by64 deterministic LCG samples starting state `0x31415926` and recurrence `state=state*1664525+1013904223 mod2^32`.

For each record, checked exact tick and ordinary orientation, sampled `wave_field::sample_landing`, decoded actual RGB ranks, compared with lattice formulas, accumulated the distinct six-byte tokens, and compared diversity with the bitset prediction.

Total comparisons =71*(16+4096)=291,952. Every comparison passed.

| Seed | Fixed diversity | Shifted diversity |
|---|---:|---:|
| 00000000 | 16 | 1530 |
| 00000001 | 16 | 1720 |
| 00004000 | 16 | 1530 |
| 00008000 | 16 | 1530 |
| 12345678 | 16 | 3060 |
| 80008000 | 16 | 1530 |
| ffffffff | 16 | 1722 |
| 7afb9e4d | 16 | 2304 |
| 31cdab48 | 16 | 2948 |

These direct checks corroborate the reduced model for selected seeds; the full-domain count relies on the orbit and parity arguments. It is incorrect to say that 4.29 billion individual seed trajectories were simulated.

### 6.8 Result chronology and reporting repair

Actual release result:4 passed,0 failed,0 ignored,0 measured,0 filtered out,0.57 seconds. The Rust experiments succeeded before the reporting script failed.

Original temporary directory `/tmp/k8dnz-m7d.fAKz1r`.

The initial AWK script had a syntax error at source line2 in a multiline if expression. The repair did not alter Rust. It re-extracted the766 histogram rows (CSV767 lines including header), checked each distinct count in order, expected class count, seed weight, total bins, total classes, total seeds, and weighted sum. It then ran `cargo test --workspace`, checked the expected totals and rechecked source hashes.

Final full workspace passed376 tests; zero failures; one intentionally ignored `vision_m6_benchmark`. M7d debug suite2.02s; M7b debug suite1.54s; M7c integration suite1.51s; M7a characterization suite0.62s. Core lib98 tests passed. These timings are per suite, not total workspace time and not universal hardware benchmarks.

M7d acceptance output:

```text
BINS=766
CLASSES=524288
SEEDS=4294967296
DIVERSITY_SUM=1304686080
HISTOGRAM_VERIFIED=true
PASSED=376
FAILED=0
IGNORED=1
M7d verification complete.
```

All six relevant hashes passed. The final evidence copy succeeded. There is no need to repeat the old failed AWK command or alter the M7d tests.

### 6.9 Preserved evidence files

Under `docs/vision-evidence-m7d/`:

| File | Displayed size |
|---|---|
| distribution-totals.txt | 90B |
| m7d-tests.txt | 55K |
| protected-integrity.txt | 243B |
| source-sha256.txt | 114B |
| temporal-distribution.csv | 13K |
| workspace-tests.txt | 115K |
| workspace-totals.txt | 30B |

The actual latest terminal output confirms this directory listing and final totals. These files are preserved locally, not confirmed committed. Do not claim publication of the checkpoint without the user's Git evidence.

---

## 7. Scientific interpretation and boundaries

### 7.1 Summary comparison

| Measure | Reference field | Candidate A |
|---|---:|---:|
| Seed width | 32 bits | 32 bits |
| Individual surface colors across heights | 147,072 | 147,072 |
| Ordered pairs at one ordinary top landing, varying seeds | 1,530 | 2,340,900 |
| Fixed full sequence family | 12,240 | 149,817,600 |
| Shifted full sequence family | 3,133,440 | 2,147,483,648 |
| Fixed sampled period | 16 | 16 |
| Shifted sampled period | 4,096 | 4,096 |
| Fixed per-seed diversity | 16 | 16 |
| Shifted per-seed diversity | 1,530 | 1,530–3,060 |
| Geometry and motion | unchanged | unchanged |
| Field ID and semantics | reference | separate `wave-a-v1` |

Pointwise alphabet capacity in bits is log2(1530)≈10.58 versus log2(2340900)≈21.16. The alphabet cardinality increased1,530-fold; the information capacity in bits approximately doubled. This does not imply that each successive emission independently contributes21.16 bits. The same seed constrains the entire sequence.

Fixed native sequence selector width grows from14 to28 bits; shifted from22 to31 bits. The information supplied by a 32-bit seed cannot exceed32 bits without other independent stored state, regardless of the number of generated output bytes.

A deterministic finite generator can emit arbitrarily long streams only by repeating or otherwise algorithmically specifying its outputs. A long output from a short seed is not a demonstration of independent-data compression. The entire current shifted sequence family has exactly2^31 distinguishable sequences for sufficient length, not `(2340900)^n` freely selectable sequences.

### 7.2 Why the mathematical work is valuable

The value of the orderly temporal distribution is that a generator which appeared to require brute-force exploration can be analyzed by exact lattice, parity, modular orbit and boundary arguments. This supports efficient classification, inverse queries, indexing, deterministic search and transparent information accounting.

The user's intuition about the importance of precise timing has an illustrative realization here: shifting the modeled duration from256 to255 ticks changes the sampled period from16 to4096 while leaving the field and geometry unchanged. This is an exact gcd phenomenon in the selected discrete model, not evidence of a unique physical interpretation of the original account.

The project has a much stronger mathematical foundation than earlier exploratory iterations because predictions were made and then checked against actual implementation outputs. That is the basis for cautious optimism, not a promise of a future breakthrough.

### 7.3 Distinctions that must remain explicit

- Physical positions are not color ranks.
- A field sample is not necessarily an authorized emission.
- Identical raw hues imply identical color rank; identical rank does not imply identical hue.
- Two seeds may share an entire top sequence while differing elsewhere on the surface.
- An orbit class ignores temporal rotation; an ordered sequence class includes the starting time.
- Fixed-seed temporal diversity is not pointwise alphabet size across seeds.
- Maximum per-seed diversity is not necessarily maximum useful predictive power.
- A single-point witness is not a joint inverse for several prescribed pairs.
- Mathematical reachability is not evidence that target data is likely under the generator.
- A rank/unrank bijection is not by itself a compression method for arbitrary files.
- A compact selector needs a known field, recipe, length and convention; their storage costs cannot be omitted in a self-contained artifact.
- Exact numerical verification is not evidence of novelty relative to published mathematics.

### 7.4 Negative results remain part of the evidence

The reference field's complementarity restricts pair diversity. The earlier arbitrary-byte timing representation expands 4,096 input bytes to6,156 descriptor bytes. Native generated sequence descriptors (15/16 bytes for4,096 reference pairs) are not independently sourced compression results. The project has not proven that Candidate A matches independent text, audio, images, or random data better than a conventional baseline.

The original legacy Genesis experiments measured different artifact formats and decoder assumptions. Do not aggregate their compression figures with the reconstruction. The historical 701-byte artifact and later standalone sizes are distinct claims and remain separately documented in the older notes.

No external novelty review, formal theorem prover certification, cross-platform independent replication, production wave codec, new security claim, or real-world compression benchmark was performed in this session.

---

## 8. M7e — proposed canonical sequence indexing

**Everything in this part is a proposed engineering design unless explicitly marked as an already verified M7b/M7d result. No M7e code has been installed or tested.**

### 8.1 Objective

Give every distinguishable consecutive ordered color-pair sequence generated by a specified recipe and prefix length one exact integer selector. Map a seed to its selector and map a selector back to a deterministic representative seed. Verify that the representative reproduces the same entire requested prefix (and the full stream when saturated).

```text
rank(seed) -> index
unrank(index) -> representative_seed
rank(unrank(index)) = index
forward(seed, n) = forward(unrank(rank(seed)), n)
```

The second equation is about observable sequence equivalence, not recovery of the original seed. Many seeds are intentionally equivalent.

The result must not enumerate or retain 2.14 billion sequences. At most the 65,536-coordinate partition and small associated index arrays are needed. This is a suggested implementation approach, not yet a measured resource result.

### 8.2 Scope restriction for the first patch

Support the two verified recipe IDs only. Both have ordinary landing orientation. Do not generalize to arbitrary motion recipes, alternate fields, arbitrary selected emission times, or file descriptors prematurely.

A future generic API can admit other verified orientations, sample schedules and periods; that requires explicit normalization, bounds and tests. Start narrow.

Keep the existing reference `SequenceIndex` and `K8S1` format unchanged. Name new APIs distinctly, e.g. `WaveSequenceIndex`, subject to inspection of current module conventions. Suggested separate source path `crates/k8dnz-core/src/vision/math/wave_sequence.rs` or an isolated experimental test-first module. No path has been chosen by the user yet.

### 8.3 Coordinate convention

Use x,y at the first authorized landing, not at tick zero. With T=255 or256:

```text
alpha1 = (L/4 + 80*(T mod4096)) modL
d = (80*T) modL
x1 = (alpha1+u_idx+v_idx) modL
y1 = (alpha1+u_idx-v_idx+L/2) modL
```

For nonempty prefixes, the first emission has no relative shift. Its quantizer partition includes coordinate0. Consequently the translated-boundary union also includes0 and the intervals may be represented as ordinary half-open intervals in [0,L) with final end L. No wraparound interval is needed for this specific first-landing convention. This simplifies class indexing and eliminates one common off-by-one error.

If a different coordinate convention is chosen, document whether the last class wraps and how selectors are ordered. Do not silently use M7b's base-before-first coordinates with M7e's first-landing rank convention.

### 8.4 Partition construction

For requested n>=1, use the effective number of samples `min(n, saturation)` with fixed saturation8, shifted66. For n=0 use one interval [0,L) and one sequence.

The saturation cap is justified by the previous exact prefix family counts and monotonic refinement. For fixed, the partition has reached the full sampled-period partition at8. For shifted, every coordinate is a singleton at66. Still preserve the original requested length in any API contract and validate that the requested final tick fits the u64 clock; a small partition is not authorization to emit beyond clock limits.

Suggested construction:

```text
present[0..L] = false
for i in 0..effective_n:
    shift = (d*i) modL
    for k in 0..K:
        b = ceil(k*L/K)
        present[(b-shift) modL] = true
starts = ascending indices of true entries
assert starts[0] == 0
ends = next start, or L for final interval
```

The empty prefix is handled before this loop.

A vector of booleans is simple, bounded and easy to audit. A packed bitset may reduce memory but is not mandatory. A sorted vector of boundaries plus deduplication is another valid choice. Do not prematurely optimize allocation behavior.

Each interval gets an ordered class number according to ascending start coordinate.

### 8.5 Parity masks and count ledger

Define mask EVEN=1, ODD=2, BOTH=3. For interval [lo,hi), width=hi-lo, nonzero. If width>=2, mask=BOTH. Otherwise mask=EVEN or ODD according to lo%2.

Let `e` and `o` be counts of exact EVEN and ODD singleton classes. Joint compatibility is `(mask_a & mask_c) != 0`.

Build a row prefix array of length m+1:

```text
row_start[0] = 0
for a in 0..m:
    allowed = m                         if mask_a == BOTH
            = m-o                       if mask_a == EVEN
            = m-e                       if mask_a == ODD
    row_start[a+1] = row_start[a]+allowed
capacity = row_start[m]
```

Check capacity=m*m-2*e*o. Use u64 products and counts. `capacity` may equal2^31 and must not be narrowed to a signed i32. Every row is nonempty because it is compatible with itself.

Precompute ordered allowed column lists for each parity, or use prefix counts of disallowed singleton classes. BOTH rows allow every column. EVEN rows skip ODD singleton columns; ODD rows skip EVEN singleton columns. This requires O(m) storage, not O(m^2).

### 8.6 Proposed ranking algorithm

Compute x1,y1 from seed. Locate class indices a,c with binary search on interval starts; select the last start<=coordinate. Since x1,y1 have matching parity, their class masks must be compatible.

Within the row, the local column rank is c minus the number of incompatible columns strictly before c. With prefix counts, this is O(1) after class lookup. With ordered allowed lists, binary search returns the local position.

```text
selector = row_start[a] + local_column_rank
```

Reject or flag inconsistent class/coordinate inputs rather than silently wrapping. A rank constructed from a valid seed cannot be out of range. The ordering is lexicographic in (A-class,C-class), skipping incompatible cells. This is not necessarily lexicographic in the complete RGB byte sequences or the original seed values.

### 8.7 Proposed unranking algorithm

For selector in [0,capacity), find the unique row a where row_start[a]<=selector<row_start[a+1]. Use binary search; do not scan billions of selectors.

Compute local column rank by subtracting row_start[a]. Select the corresponding allowed column c from the precomputed list or by inverse prefix-count search.

Then choose a common parity from the mask intersection. Suggested deterministic rule: prefer even if allowed, otherwise odd. Choose the smallest coordinate of that parity in each class.

```text
x = lo_a + ((chosen_parity - lo_a) mod2)
y = lo_c + ((chosen_parity - lo_c) mod2)
```

Verify x<hi_a and y<hi_c. Then solve the two exact integer halves, subtract alpha1, reduce moduloL and assemble the seed. Calculate its kernel alias `seed ^ 0x80008000`; choose the numerically smaller of the two for this coordinate pair.

**Important naming caveat:** choosing smallest same-parity coordinates and then the smaller kernel alias gives a deterministic representative. It does not automatically give the globally smallest numeric seed in the whole sequence equivalence class when intervals have width>1. Call it a canonical representative defined by the convention, not a minimum seed, unless a separate minimization proof is implemented. This choice is provisional and must be documented before freezing a format.

For n=0, choose seed0 as the special representative. All seeds rank to0. For out-of-range selectors return a typed error or None per the new API contract.

### 8.8 Exact inverse checks

For a raw coordinate pair of matching parity:

```text
u_idx = ((x+y-L/2)/2 - alpha1) modL
v_idx = ((x-y+L/2)/2) modL
```

Substitute into the original affine equations and recover x,y exactly. Prove the kernel alias by XOR and verify with the public field. Use signed i64 intermediates for the half expressions. Do not cast a negative value to usize before Euclidean reduction.

The rank/unrank proof comprises:

1. Each valid seed maps to exactly one pair of coordinate classes.
2. Class pairs are reachable iff their masks intersect.
3. The class-pair ordering bijects all compatible ordered pairs to contiguous selectors.
4. The representative selection chooses a coordinate in each interval and a common parity.
5. The inverse affine map produces a real seed for that pair of coordinates.
6. The representative maps back to the same class pair.
7. The partition property guarantees equality of observable rank vectors.
8. The rank-to-RGB mapping is bijective at top brightness, hence the ordered pair bytes are equal at all specified indices.

### 8.9 Expected capacity and limits

Verified values from M7b must be regression anchors: prefix1=2,340,900; prefix2=9,363,600; prefix4=37,454,400. Fixed prefix8=149,817,600. Shifted prefix8=139,420,800; prefix16=505,699,200; prefix32=1,835,954,468; prefix64=2,146,875,248; prefix66=2,147,483,648.

For arbitrary n beyond saturation, count is unchanged, but requested outputs still have length n. A constructor must decide whether a length outside the valid tick clock is rejected, or whether it represents a purely mathematical sequence with no executable clock semantics. Prefer rejection or a clearly distinct abstract mode. The existing `ClosedForm` contract checks `T*index` overflow. Do not claim valid machine outputs outside it.

Selection bits for capacity C>=1 are ceil(log2 C), with zero bits for C=1. An exact integer implementation can use the bit width of C-1. A selector with width28 or31 is not a whole-byte size until padding and metadata are specified.

### 8.10 Test-first plan

Proposed tests (names not frozen):

- Partition construction and contiguous coverage for both recipes and selected prefixes.
- Compare every coordinate's class with independent rank-vector equivalence for tractable prefixes; ensure no distinct classes share rank vectors.
- Exact counts at every established M7b checkpoint, with saturation boundaries n=7/8 and n=65/66 explicitly checked.
- Empty prefix capacity1, rank(any seed)=0, unrank(0) deterministic, reject1.
- Class masks correct for singleton and multi-coordinate intervals.
- Independent small-lattice rank/unrank exhaustive oracle, including opposite parity singleton exclusions.
- Rank(unrank(i))=i for all selectors of small cases and broad deterministic probes of large cases.
- Exhaustive first-emission selector test across2,340,900 ranks if practical in release, otherwise separate bounded test or benchmark with honest coverage reporting.
- Row boundary selectors: first/last in each row, first and last overall, invalid capacity and u64::MAX.
- Kernel alias equality for representative seeds at all top emissions of selected recipes.
- Forward replay equivalence through real authorized motion records, not just helper-to-helper comparisons.
- Demonstrate n-limited equivalence need not preserve full stream when n<saturation.
- Saturated prefixes reproduce full sampled periods for a deterministic seed/index sample.
- Reject overflow lengths or handle according to declared abstract mode.
- Verify no production reference regression or descriptor change.

To avoid an impractical cross-product, test mathematical partition uniqueness separately from selector arithmetic and forward replay. Use exhaustive reduced cases, targeted edge cases and deterministic large-domain probes. Do not assert that a finite random sample is an exhaustive proof of all 2^31 selector round trips.

### 8.11 M7e acceptance gate

The milestone is complete only after the ordering and representative convention are explicit, the exact capacity results reproduce, proof obligations are documented, implementation tests pass, actual forward replay agrees, old reference behavior remains unchanged, full workspace regression passes, and evidence is preserved.

The expected total workspace test count depends on how many tests are added; start from376 and count actual test executions. Do not predeclare a final count before implementation.

Suggested evidence folder `docs/vision-evidence-m7e/`. Record source fingerprints, release targeted tests, workspace logs, test totals, any benchmark data, and model/selector version decisions. If `mod.rs` is intentionally changed, archive the pre-change fingerprint and record the allowed new fingerprint. Do not overwrite the historical M7c evidence ledger.

---

## 9. Later research plan (not current work)

### 9.1 M7f: inverse mathematics

After canonical sequence indexing, implement exact inverse operations for arbitrary reachable RGB pairs at specified real emission indices. A single pair determines intervals in x and y, not a unique seed. At several indices translate the target rank intervals back to a common first-landing coordinate system and intersect them separately for A and C. Then apply parity compatibility and the two-to-one seed kernel.

Use half-open circular intervals with exact integer boundaries. Explicitly support wrapping by splitting arcs into linear components if needed. For a nonempty constraint set all individual rank arcs are short; verify the intersection semantics, including empty, singleton and wrapping cases. For no constraints all seeds remain valid. Duplicate constraints must not change the feasible set; conflicting constraints at the same index must produce no solutions.

Expose a witness seed and exact solution count, preferably a compact description of the feasible set rather than a huge list. For interval sets, total multiplicity is `2*(E_A*E_C + O_A*O_C)` using the parity counts of their disjoint unions. Reject invalid RGB, non-landing targets and overflow. Forward-verify all returned witnesses.

An additional inverse direction: given a fixed seed and target pair, find all matching indices in one sampled period; exploit the affine progression and quantizer intervals rather than simulate unbounded ticks. Count all index matches, not just the first. Extend to arbitrary selected indices only after the consecutive indexing contract is stable.

### 9.2 M7g: alternate fields, controlled comparison

Candidate B in earlier notes allows time-varying differential v(t), possibly through a small deterministic periodic wave. Candidate C explores direct symmetric/antisymmetric RGB-channel decomposition. Neither is implemented as of this handoff. See Appendix C for the original hypotheses.

A time-varying differential can break the constant relative displacement used in Candidate A's temporal orbit analysis. It may increase per-seed temporal diversity but can complicate inversion, shorten or lengthen periods depending on aliasing, and consume more parameter bits. Preserve deterministic sampling of one shared surface. Compare at identical seed budgets and mechanics. No added parameter is free information.

Measure surface palette, exact pointwise pair coverage, quantization collisions, prefix capacity, period, temporal diversity distribution, index/inverse complexity and resource costs. Preserve Candidate A as a baseline even if another family is explored. Do not switch fields solely because one produces visually richer colors.

### 9.3 M7h: consolidated specification

Document the reference and experimental field identifiers, unchanged motion, candidate equations, seed decomposition, quantization, lattice and kernel, exact capacities and temporal histogram, source hashes, independent test evidence, versioning rules, limitations, and M7e/M7f contracts once verified. Distinguish derivations from exact finite enumerations, and proven results from future proposals. Use no target-specific data.

No new production descriptor should be introduced until the selector contract is stable. If a descriptor is eventually designed, use a distinct format/version and account for field ID, recipe ID, length, selector width, padding, framing, error handling and limits. Preserve reference K8S1/K8T1 semantics.

### 9.4 M8: independent-data experiments (deferred)

Only after mathematical research and explicit user approval should independent-data encoding resume. Freeze held-out corpora before tuning. Include synthetic low-complexity, shuffled, random and already-compressed controls; account for every model, seed, schedule, residual and framing bit. Ensure decoder does not read the source file or any external target-specific dictionary. Compare with relevant conventional baselines under clear settings and measure both compression and time/memory.

A generated stream matching itself is a useful positive control, not the main result. Show negative cases honestly. No universal lossless compression of all arbitrary inputs to shorter objects is possible. The original aspiration to find very compact descriptions of structured data remains research, not a verified performance claim.

---

## 10. Evidence, startup and closeout

### 10.1 Full workspace progression

| Checkpoint | Passed | Failed | Ignored |
|---|---:|---:|---:|
| M6 corrected baseline | 352 | 0 | 1 |
| M7a | 358 | 0 | 1 |
| M7b | 365 | 0 | 1 |
| M7c | 372 | 0 | 1 |
| M7d | 376 | 0 | 1 |

The totals are executions across workspace targets. Some shared test modules are compiled into multiple targets; these are not necessarily 376 distinct test functions. The sole ignored benchmark was separately executed earlier. Compiler warnings are legacy unused imports, variables and dead code; they are not new M7d failures. No warning cleanup was requested.

### 10.2 Safe first verification (paste into Terminal)

This checks the existing evidence and current protected files before new development. It is a suggested command, not a command executed in preparing this handoff.

```bash
(
set -e
set -o pipefail
cd /Users/mymac/Desktop/K8DNZ
unset UPDATE_GOLDENS
rustc --version
cargo --version
shasum -a 256 -c docs/vision-evidence-m7c/source-sha256.txt
shasum -a 256 -c docs/vision-evidence-m7d/source-sha256.txt
cat docs/vision-evidence-m7d/distribution-totals.txt
cat docs/vision-evidence-m7d/workspace-totals.txt
wc -l docs/vision-evidence-m7d/temporal-distribution.csv
ls -lh docs/vision-evidence-m7b docs/vision-evidence-m7c docs/vision-evidence-m7d
)
```

Expected at the accepted M7d state: six source checks OK, BINS766, CLASSES524288, SEEDS4294967296, DIVERSITY_SUM1304686080, HISTOGRAM_VERIFIED=true, PASSED376, FAILED0, IGNORED1, CSV767 lines. If the user has made intentional changes afterward, inspect and reconcile before proceeding. A hash mismatch is a blocker for blindly applying a patch, not permission to restore old files automatically.

### 10.3 Targeted regression commands (only when needed)

```bash
(
set -e
set -o pipefail
cd /Users/mymac/Desktop/K8DNZ
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --release --test vision_field_wave_math
cargo test -p k8dnz-core --release --lib vision::wave_field_tests
cargo test -p k8dnz-core --release --test vision_wave_field
cargo test -p k8dnz-core --release --test vision_wave_alphabet -- --nocapture --test-threads=1
cargo test --workspace
)
```

All commands have been used in equivalent forms during the session. Running them again is optional for startup if source integrity matches; run relevant targeted suites and the workspace after meaningful M7e changes.

### 10.4 Fresh bundle generation

The existing `scripts/make_codebundle.sh` generated the previous bundles. Inspect its current usage before invoking it; do not guess whether it overwrites an existing file or includes evidence/private materials. A fresh bundle should include the actual corrected M7c test module and the new M7d integration file. Keep sensitive original visual material private unless the user elects to publish it.

### 10.5 Closeout checklist

- [x] M7d four release experiments passed.
- [x] Corrected complete histogram accounting passed.
- [x] Full workspace passed376/0/1.
- [x] M7c/M7d source fingerprint checks passed.
- [x] M7d evidence copied to persistent repository folder.
- [x] M7d identified as the session's final implementation checkpoint.
- [x] Comprehensive carryover prepared in this document.
- [ ] Confirm updated build plan reflects M7b–M7d completion and M7e next.
- [ ] Confirm M7a stale status and consolidate mathematical docs if desired.
- [ ] Generate and supply post-M7d source bundle.
- [ ] User decides on local commit/push and performs Git operations manually.
- [ ] Start M7e in the next session, not during this closeout.

### 10.6 Record for each subsequent patch

Record date and starting source state; objective; new and edited paths; allowed changes; protected hash list; exact definitions and provisional choices; test commands and actual counts; negative cases; benchmark environment; output/evidence directory; limitations; final verified status; next task. Preserve both failures and successful repair evidence. Never replace older experimental results merely because a new result looks better.

### 10.7 Handoff preparation disclosures

This document was assembled from supplied project files, the newest available source bundle, and actual terminal transcripts. It does not represent a new Cargo run, a live Mac filesystem inspection, or a Git operation. No repository source was modified for this handoff. The exact repaired M7c test files and M7d test file must come from the current checkout or fresh bundle; their accepted fingerprints and test evidence are included. The M7e proposed coordinate origin, lexicographic ordering, parity choice and representative selection are engineering recommendations, not user-approved frozen formats or already-tested code.

The historical appendix is intentionally retained to preserve detailed M1–M7a mathematics, API contracts and prior experiments. Its status tables and restart instructions describe the earlier checkpoint and are superseded by Parts1–10 here. Evidence excerpts are copied from user-supplied logs, with only section selection and Markdown fencing; the full original workspace logs remain in the repository evidence folders as reported by the user.

**Final resume point: M7e. No remaining M7d repair. No compression work.**

---

# Appendix A — selected source from the December 13 19:52:57 UTC bundle

The following sections are extracted from `codebundle(4).md`. They are included as technical reference, not commands to overwrite existing source. They predate the M7c test relocation. Only the unchanged M7b test and M7c production adapter are reproduced here; the stale integration arrangement is deliberately omitted. The code fences and source headings come from the bundle.

## crates/k8dnz-core/src/vision/wave_field.rs

```rust
use super::field::color_at as reference_color_at;
use super::{MotionEvent, Stage, TickRecord};

use crate::fixed::turn32::Turn32;
use crate::signal::token::{Rgb, RgbPairToken};

pub const FIELD_ID: &str = "wave-a-v1";

const Q: i64 = 1i64 << 32;
const H: i64 = Q / 2;
const L: i64 = 1i64 << 16;

fn triangle(phase: Turn32) -> i64 {
    let p = i64::from(phase.0);
    let distance = p.min(Q - p);

    H - 2 * distance
}

fn split_seed(seed: u32) -> (i64, i64) {
    let common = i64::from(seed >> 16) * L;
    let differential = i64::from(seed as u16 as i16) * L;

    (common, differential)
}

fn effective_seed(phase: Turn32, seed: u32) -> u32 {
    let (common, differential) = split_seed(seed);

    let displacement =
        (i128::from(differential) * i128::from(triangle(phase)) / i128::from(H)) as i64;

    (common + displacement).rem_euclid(Q) as u32
}

pub fn color_at(phase: Turn32, j: u32, n: u32, tick: u64, seed: u32) -> Option<Rgb> {
    reference_color_at(phase, j, n, tick, effective_seed(phase, seed))
}

pub fn sample_landing(record: &TickRecord, seed: u32) -> Option<RgbPairToken> {
    if !matches!(record.event, MotionEvent::Emit { .. }) {
        return None;
    }

    if record.stage != Stage::Climb
        || record.tick == 0
        || record.cycle == 0
        || record.total_climb_steps == 0
        || record.climb_step != Some(record.total_climb_steps)
    {
        return None;
    }

    if record.a != Turn32::ZERO && record.a != Turn32::HALF {
        return None;
    }

    if record.c != record.a.wrapping_add(Turn32::HALF) {
        return None;
    }

    let n = record.total_climb_steps;

    let a = color_at(record.a, n, n, record.tick, seed)?;

    let c = color_at(record.c, n, n, record.tick, seed)?;

    Some(RgbPairToken { a, c })
}

```

---

## crates/k8dnz-core/tests/vision_field_wave_math.rs

```rust
use std::collections::BTreeSet;
use std::num::NonZeroU64;

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::vision::color_at;
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;

const Q: i64 = 1i64 << 32;
const H: i64 = Q / 2;
const L: i64 = 1i64 << 16;
const K: i64 = 1530;

fn wrap(x: i64, modulus: i64) -> i64 {
    x.rem_euclid(modulus)
}

fn ceil_div(n: i64, d: i64) -> i64 {
    n / d + i64::from(n % d != 0)
}

fn triangle(p: u32) -> i64 {
    let p = i64::from(p);
    let d = p.min(Q - p);
    H - 2 * d
}

fn displacement(p: u32, v: i64) -> i64 {
    ((i128::from(v) * i128::from(triangle(p))) / i128::from(H)) as i64
}

fn split_seed(seed: u32) -> (i64, i64) {
    let u = i64::from(seed >> 16) * L;
    let v = i64::from(seed as u16 as i16) * L;
    (u, v)
}

fn baseline_rgb(p: u32, j: u32, n: u32, tick: u64, seed: u32) -> [u8; 3] {
    let rgb = color_at(Turn32(p), j, n, tick, seed).expect("valid field coordinates");

    [rgb.r, rgb.g, rgb.b]
}

fn candidate_rgb(p: u32, j: u32, n: u32, tick: u64, seed: u32) -> [u8; 3] {
    let (u, v) = split_seed(seed);
    let offset = wrap(u + displacement(p, v), Q);

    baseline_rgb(p, j, n, tick, offset as u32)
}

fn candidate_pair(p: u32, tick: u64, seed: u32) -> [u8; 6] {
    let a = candidate_rgb(p, 128, 128, tick, seed);

    let c = candidate_rgb(p.wrapping_add(H as u32), 128, 128, tick, seed);

    [a[0], a[1], a[2], c[0], c[1], c[2]]
}

fn rgb_for_rank(rank: i64) -> [u8; 3] {
    assert!((0..K).contains(&rank));

    let up = (rank % 255) as u8;
    let down = 255 - up;

    match rank / 255 {
        0 => [255, up, 0],
        1 => [down, 255, 0],
        2 => [0, 255, up],
        3 => [0, down, 255],
        4 => [up, 0, 255],
        5 => [255, 0, down],
        _ => unreachable!(),
    }
}

fn complementary(a: [u8; 3], c: [u8; 3], b: u8) -> bool {
    a.iter()
        .zip(c.iter())
        .all(|(&x, &y)| u16::from(x) + u16::from(y) == u16::from(b))
}

fn rank_bounds(rank: i64) -> (i64, i64) {
    (ceil_div(rank * L, K), ceil_div((rank + 1) * L, K))
}

fn even_coordinate(rank: i64) -> i64 {
    let (lo, hi) = rank_bounds(rank);
    let x = lo + lo.rem_euclid(2);

    assert!(x < hi);

    x
}

fn inverse_witness(rank_a: i64, rank_c: i64, tick: u64) -> u32 {
    let x = even_coordinate(rank_a);
    let y = even_coordinate(rank_c);

    let a = wrap(L / 4 + 80 * (tick % 4096) as i64, L);

    let c = (x + y - L / 2) / 2;
    let v = (x - y + L / 2) / 2;

    let u = wrap(c - a, L);
    let v = wrap(v, L);

    ((u as u32) << 16) | v as u32
}

fn boundary_classes(cycle_ticks: i64, prefix: i64) -> (u64, u64, u64) {
    assert!(prefix > 0);

    let mut boundaries = vec![false; L as usize];

    for t in 1..=prefix {
        let shift = wrap(80 * cycle_ticks * t, L);

        for rank in 0..K {
            let boundary = ceil_div(rank * L, K);
            let translated = wrap(boundary - shift, L);

            boundaries[translated as usize] = true;
        }
    }

    let starts: Vec<i64> = boundaries
        .iter()
        .enumerate()
        .filter_map(|(i, &present)| present.then_some(i as i64))
        .collect();

    let mut even_only = 0u64;
    let mut odd_only = 0u64;

    for i in 0..starts.len() {
        let start = starts[i];

        let end = if i + 1 < starts.len() {
            starts[i + 1]
        } else {
            starts[0] + L
        };

        let width = end - start;

        assert!(width > 0);

        if width == 1 {
            if start % 2 == 0 {
                even_only += 1;
            } else {
                odd_only += 1;
            }
        }
    }

    (starts.len() as u64, even_only, odd_only)
}

fn sequence_capacity(cycle_ticks: i64, prefix: i64) -> u64 {
    let (m, e, o) = boundary_classes(cycle_ticks, prefix);
    m * m - 2 * e * o
}

#[test]
fn vision_m7b_triangle_symmetry() {
    assert_eq!(triangle(0), H);
    assert_eq!(triangle((Q / 4) as u32), 0);
    assert_eq!(triangle(H as u32), -H);
    assert_eq!(triangle((3 * Q / 4) as u32), 0);
    assert_eq!(triangle(u32::MAX), H - 2);

    for i in 0..65536u32 {
        let p = i << 16;
        let opposite = p.wrapping_add(H as u32);

        assert_eq!(triangle(p), -triangle(opposite));

        for k in [2u32, 4, 6] {
            assert_eq!(
                triangle(p.wrapping_mul(k)),
                triangle(opposite.wrapping_mul(k))
            );
        }

        for k in [1u32, 3, 5] {
            assert_eq!(
                triangle(p.wrapping_mul(k)),
                -triangle(opposite.wrapping_mul(k))
            );
        }
    }

    for p in [0, 1, 3, 123456789, u32::MAX] {
        for v in [-H, -1234567, -1, 0, 1, 1234567, H - 1] {
            assert_eq!(
                displacement(p, v),
                -displacement(p.wrapping_add(H as u32), v)
            );
        }
    }
}

#[test]
fn vision_m7b_integer_decomposition() {
    for b in 0i64..=16 {
        for a in 0..=b {
            for c in 0..=b {
                let e2 = a + c;
                let o2 = a - c;

                assert!((0..=2 * b).contains(&e2));
                assert!(o2.abs() <= e2.min(2 * b - e2));
                assert_eq!(e2.rem_euclid(2), o2.rem_euclid(2));

                assert_eq!((e2 + o2) / 2, a);
                assert_eq!((e2 - o2) / 2, c);
            }
        }

        for e2 in -1..=2 * b + 1 {
            for o2 in -2 * b - 1..=2 * b + 1 {
                let valid = e2 >= 0
                    && e2 <= 2 * b
                    && o2.abs() <= e2.min(2 * b - e2)
                    && e2.rem_euclid(2) == o2.rem_euclid(2);

                let reconstructs = (e2 + o2) % 2 == 0
                    && (e2 - o2) % 2 == 0
                    && (0..=b).contains(&((e2 + o2) / 2))
                    && (0..=b).contains(&((e2 - o2) / 2));

                assert_eq!(valid, reconstructs);
            }
        }
    }
}

#[test]
fn vision_m7b_reference_and_negative_controls() {
    for p in [0u32, 1, 123456789, H as u32, u32::MAX] {
        let opposite = p.wrapping_add(H as u32);

        for j in [0u32, 1, 64, 127, 128] {
            let brightness = (128 + 127 * j / 128) as u8;

            for tick in [0, 1, 256, 4095, u64::MAX] {
                for seed in [0u32, 0x00010000, 0x80000000, 0xffff0000] {
                    assert_eq!(
                        candidate_rgb(p, j, 128, tick, seed),
                        baseline_rgb(p, j, 128, tick, seed)
                    );
                }

                let even_a = triangle(p.wrapping_mul(2)) as u32;
                let even_c = triangle(opposite.wrapping_mul(2)) as u32;

                assert_eq!(even_a, even_c);

                let a = baseline_rgb(p, j, 128, tick, even_a);
                let c = baseline_rgb(opposite, j, 128, tick, even_c);

                assert!(complementary(a, c, brightness));
            }
        }
    }

    let reference = candidate_pair(0, 256, 0);

    assert_eq!(reference, [0x00, 0xa0, 0xff, 0xff, 0x5f, 0x00]);

    let identical = candidate_pair(0, 256, 0x00004000);

    assert_eq!(identical, [0xdf, 0x00, 0xff, 0xdf, 0x00, 0xff]);

    assert!(!complementary(
        [identical[0], identical[1], identical[2]],
        [identical[3], identical[4], identical[5]],
        255,
    ));

    let swapped = candidate_pair(H as u32, 256, 0x00004001);
    let original = candidate_pair(0, 256, 0x00004001);

    assert_eq!(
        swapped,
        [
            original[3],
            original[4],
            original[5],
            original[0],
            original[1],
            original[2],
        ]
    );
}

#[test]
fn vision_m7b_reduced_lattice_kernel() {
    for modulus in [16i64, 32, 64] {
        let mut counts = vec![0u32; (modulus * modulus) as usize];

        for u in 0..modulus {
            for v in 0..modulus {
                let x = wrap(u + v, modulus);
                let y = wrap(u - v, modulus);

                counts[(x * modulus + y) as usize] += 1;
            }
        }

        for x in 0..modulus {
            for y in 0..modulus {
                let expected = if x % 2 == y % 2 { 2 } else { 0 };

                assert_eq!(counts[(x * modulus + y) as usize], expected);
            }
        }
    }
}

#[test]
fn vision_m7b_full_rank_pair_witnesses() {
    let mut width_42 = 0u64;
    let mut width_43 = 0u64;

    for rank in 0..K {
        let (lo, hi) = rank_bounds(rank);

        match hi - lo {
            42 => width_42 += 1,
            43 => width_43 += 1,
            width => panic!("unexpected rank width {width}"),
        }

        assert!(lo + lo.rem_euclid(2) < hi);
        assert!(lo + 1 - lo.rem_euclid(2) < hi);
    }

    assert_eq!(width_42, 254);
    assert_eq!(width_43, 1276);

    let mut witnesses = 0u64;

    for rank_a in 0..K {
        for rank_c in 0..K {
            let seed = inverse_witness(rank_a, rank_c, 256);
            let actual = candidate_pair(0, 256, seed);

            let a = rgb_for_rank(rank_a);
            let c = rgb_for_rank(rank_c);

            let expected = [a[0], a[1], a[2], c[0], c[1], c[2]];

            assert_eq!(
                actual, expected,
                "rank_a={rank_a} rank_c={rank_c} seed={seed:08x}"
            );

            witnesses += 1;
        }
    }

    assert_eq!(witnesses, 2_340_900);

    println!("M7B_RANK_WIDTH_42={width_42}");
    println!("M7B_RANK_WIDTH_43={width_43}");
    println!("M7B_WITNESSES={witnesses}");
}

#[test]
fn vision_m7b_exact_sequence_capacity() {
    let cases = [
        (256, 1, 2_340_900),
        (256, 2, 9_363_600),
        (256, 4, 37_454_400),
        (256, 8, 149_817_600),
        (256, 16, 149_817_600),
        (255, 1, 2_340_900),
        (255, 2, 9_363_600),
        (255, 4, 37_454_400),
        (255, 8, 139_420_800),
        (255, 16, 505_699_200),
        (255, 32, 1_835_954_468),
        (255, 64, 2_146_875_248),
        (255, 66, 2_147_483_648),
    ];

    for (cycle, prefix, expected) in cases {
        let actual = sequence_capacity(cycle, prefix);

        assert_eq!(actual, expected, "cycle={cycle} prefix={prefix}");

        println!("M7B_CAPACITY cycle={cycle} prefix={prefix} sequences={actual}");
    }

    assert_eq!(boundary_classes(256, 8), (12_240, 0, 0));

    assert!(boundary_classes(255, 65).0 < 65_536);

    assert_eq!(boundary_classes(255, 66), (65_536, 32_768, 32_768));

    println!("M7B_FIXED_SATURATION=8");
    println!("M7B_SHIFTED_SATURATION=66");
}

#[test]
fn vision_m7b_authorized_timing_and_periods() {
    for (recipe_id, cycle, period) in [
        (RecipeId::FixedV1, 256u64, 16u64),
        (RecipeId::ShiftedV1, 255u64, 4096u64),
    ] {
        let model = ClosedForm::new(recipe_id.recipe(), 0).unwrap();

        assert_eq!(model.cycle_ticks(), Some(cycle));

        assert!(model.record_at(cycle - 1).unwrap().event.pair().is_none());

        for seed in [0u32, 0x00004000, 0x00008000, 0x12345678, u32::MAX] {
            let mut pairs = BTreeSet::new();

            for index in 1..=period {
                let record = model
                    .emission_at(NonZeroU64::new(index).unwrap())
                    .unwrap()
                    .unwrap();

                assert_eq!(record.tick, index * cycle);
                assert!(record.event.pair().is_some());
                assert_eq!(record.a.0, 0);
                assert_eq!(record.c.0, H as u32);

                let pair = candidate_pair(record.a.0, record.tick, seed);

                assert_eq!(
                    pair,
                    candidate_pair(record.a.0, record.tick + period * cycle, seed,)
                );

                assert_ne!(
                    pair,
                    candidate_pair(record.a.0, record.tick + (period / 2) * cycle, seed,)
                );

                assert_eq!(
                    pair,
                    candidate_pair(record.a.0, record.tick, seed ^ 0x80008000,)
                );

                pairs.insert(pair);
            }

            if cycle == 256 {
                assert_eq!(pairs.len(), 16);
            } else {
                assert!((1530..=3060).contains(&pairs.len()));
            }

            println!(
                "M7B_DIVERSITY cycle={cycle} seed={seed:08x} period={period} distinct={}",
                pairs.len()
            );
        }
    }

    for seed in [0, 0x12345678, u32::MAX] {
        assert_eq!(
            candidate_pair(0, u64::MAX, seed),
            candidate_pair(0, 4095, seed)
        );
    }
}

```

---


---

# Appendix B — Selected actual terminal evidence, M7b through M7d

The following excerpts are copied from the uploaded terminal transcripts. They are historical outputs, not shell commands to execute. Full workspace logs are already recorded in the local repository evidence directories where confirmed above. Compiler warning blocks and unrelated test details are omitted here to focus on the current mathematics; the earlier handoff retains earlier benchmark and regression detail.

## B.1 M7b release results

Source: `Pasted text(20261213-194333).txt`, lines 69–110.

```text

running 7 tests
M7B_DIVERSITY cycle=256 seed=00000000 period=16 distinct=16
M7B_DIVERSITY cycle=256 seed=00004000 period=16 distinct=16
M7B_DIVERSITY cycle=256 seed=00008000 period=16 distinct=16
M7B_DIVERSITY cycle=256 seed=12345678 period=16 distinct=16
M7B_DIVERSITY cycle=256 seed=ffffffff period=16 distinct=16
M7B_CAPACITY cycle=256 prefix=1 sequences=2340900
test vision_m7b_reduced_lattice_kernel ... ok
test vision_m7b_reference_and_negative_controls ... ok
test vision_m7b_integer_decomposition ... ok
M7B_CAPACITY cycle=256 prefix=2 sequences=9363600
M7B_CAPACITY cycle=256 prefix=4 sequences=37454400
M7B_CAPACITY cycle=256 prefix=8 sequences=149817600
test vision_m7b_triangle_symmetry ... ok
M7B_CAPACITY cycle=256 prefix=16 sequences=149817600
M7B_CAPACITY cycle=255 prefix=1 sequences=2340900
M7B_CAPACITY cycle=255 prefix=2 sequences=9363600
M7B_CAPACITY cycle=255 prefix=4 sequences=37454400
M7B_CAPACITY cycle=255 prefix=8 sequences=139420800
M7B_DIVERSITY cycle=255 seed=00000000 period=4096 distinct=1530
M7B_CAPACITY cycle=255 prefix=16 sequences=505699200
M7B_CAPACITY cycle=255 prefix=32 sequences=1835954468
M7B_DIVERSITY cycle=255 seed=00004000 period=4096 distinct=1530
M7B_CAPACITY cycle=255 prefix=64 sequences=2146875248
M7B_DIVERSITY cycle=255 seed=00008000 period=4096 distinct=1530
M7B_CAPACITY cycle=255 prefix=66 sequences=2147483648
M7B_DIVERSITY cycle=255 seed=12345678 period=4096 distinct=3060
M7B_FIXED_SATURATION=8
M7B_SHIFTED_SATURATION=66
M7B_DIVERSITY cycle=255 seed=ffffffff period=4096 distinct=1722
test vision_m7b_exact_sequence_capacity ... ok
test vision_m7b_authorized_timing_and_periods ... ok
M7B_RANK_WIDTH_42=254
M7B_RANK_WIDTH_43=1276
M7B_WITNESSES=2340900
test vision_m7b_full_rank_pair_witnesses ... ok

test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.15s


Evidence directory: /tmp/k8dnz-m7b.p8vT0Q
```

## B.2 M7b workspace totals and source fingerprint

```text
=== WORKSPACE TEST TOTALS ===
PASSED=365
FAILED=0
IGNORED=1

=== M7B SOURCE FINGERPRINT ===
eb55038b32b4f145bcec7a6c53a8ef116caff44b8cdb4a8cceff01441ac8282d  crates/k8dnz-core/tests/vision_field_wave_math.rs

Evidence directory: /tmp/k8dnz-m7b.p8vT0Q

```

## B.3 M7c repair, internal and public API release tests

Source: `Pasted text(20261213-195841).txt`, selected repair and verification sections.

```text
=== PROTECTED SOURCE INTEGRITY ===
crates/k8dnz-core/src/vision/wave_field.rs: OK
crates/k8dnz-core/src/vision/field.rs: OK
crates/k8dnz-core/src/vision/dynamics.rs: OK
crates/k8dnz-core/src/vision/emission.rs: OK
crates/k8dnz-core/src/vision/recipe.rs: OK
crates/k8dnz-core/tests/vision_field_wave_math.rs: OK

=== INTERNAL TESTS ===
fn vision_m7c_golden_pairs_and_orientation() {
fn vision_m7c_rejects_missed_and_invalid_landings() {

=== INTEGRATION TESTS ===
fn vision_m7c_independent_surface_oracle() {
fn vision_m7c_zero_differential_matches_reference() {
fn vision_m7c_sequential_and_direct_agree() {
fn vision_m7c_kernel_and_temporal_period() {
fn vision_m7c_full_alphabet_through_public_api() {

=== TEST COUNT ===
INTERNAL=2
INTEGRATION=5

Backup directory: /tmp/k8dnz-m7c-repair.f8vTtP

Evidence directory: /tmp/k8dnz-m7c-verified.T76fSV

=== M7C INTERNAL TESTS ===
     Running unittests src/lib.rs (target/release/deps/k8dnz_core-2a13e8eadf9915e0)

running 2 tests
M7C_REFERENCE_PAIR=[00, a0, ff, ff, 5f, 00]
M7C_IDENTICAL_PAIR=[df, 00, ff, df, 00, ff]
test vision::wave_field_tests::vision_m7c_golden_pairs_and_orientation ... ok
test vision::wave_field_tests::vision_m7c_rejects_missed_and_invalid_landings ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 96 filtered out; finished in 0.00s


=== M7C PUBLIC API TESTS ===
     Running tests/vision_wave_field.rs (target/release/deps/vision_wave_field-5ab185870f3036da)

running 5 tests
M7C_AUTHORIZED cycle=256 emissions=3
test vision_m7c_kernel_and_temporal_period ... ok
M7C_AUTHORIZED cycle=255 emissions=3
test vision_m7c_zero_differential_matches_reference ... ok
test vision_m7c_sequential_and_direct_agree ... ok
M7C_SURFACE_ORACLE_CHECKS=123360
test vision_m7c_independent_surface_oracle ... ok
M7C_PUBLIC_API_WITNESSES=2340900
test vision_m7c_full_alphabet_through_public_api ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.08s

=== WORKSPACE TOTALS ===
PASSED=372
FAILED=0
IGNORED=1

=== SOURCE FINGERPRINTS ===
34ffe4f55c493fb4217f8d4f75522674b00819ee46a71d0ffa93008323cdf691  crates/k8dnz-core/src/vision/mod.rs
c27c975737447deb27113ad0dd27f846d6706287ac6d3b6418f1d682597383e0  crates/k8dnz-core/src/vision/wave_field.rs
815e45e6d8249939fbd101cdb9d1e3145a2a3ab015e0ac691ad075b9f6fcae71  crates/k8dnz-core/src/vision/wave_field_tests.rs
8a97d078f69cac0c41d6809fd84ac8ef54e1b5799e29eebdb265c00fcd490073  crates/k8dnz-core/tests/vision_wave_field.rs
eb55038b32b4f145bcec7a6c53a8ef116caff44b8cdb4a8cceff01441ac8282d  crates/k8dnz-core/tests/vision_field_wave_math.rs

=== M7C VERIFICATION SUMMARY ===
/tmp/k8dnz-m7c-verified.T76fSV/internal-tests.txt:M7C_REFERENCE_PAIR=[00, a0, ff, ff, 5f, 00]
/tmp/k8dnz-m7c-verified.T76fSV/internal-tests.txt:M7C_IDENTICAL_PAIR=[df, 00, ff, df, 00, ff]
/tmp/k8dnz-m7c-verified.T76fSV/integration-tests.txt:M7C_AUTHORIZED cycle=256 emissions=3
/tmp/k8dnz-m7c-verified.T76fSV/integration-tests.txt:M7C_AUTHORIZED cycle=255 emissions=3
/tmp/k8dnz-m7c-verified.T76fSV/integration-tests.txt:M7C_SURFACE_ORACLE_CHECKS=123360
/tmp/k8dnz-m7c-verified.T76fSV/integration-tests.txt:M7C_PUBLIC_API_WITNESSES=2340900

Evidence directory: /tmp/k8dnz-m7c-verified.T76fSV
```

## B.4 M7d initial release output, complete direct comparisons and full histogram

Source: `Pasted text(20261213-200436).txt`, lines 98–1041. The full sequence of 766 histogram bins is retained for independent checking. The first and last bins have different frequencies; every intervening even bin has the same frequency. The Rust test runner prefixes some initial output markers with test names.

```text
   Compiling k8dnz-core v0.1.0 (/Users/mymac/Desktop/K8DNZ/crates/k8dnz-core)
    Finished `release` profile [optimized] target(s) in 1.83s
     Running tests/vision_wave_alphabet.rs (target/release/deps/vision_wave_alphabet-8873b915c8a8e593)

running 4 tests
test vision_m7d_actual_emissions_match_temporal_prediction ... M7D_ACTUAL cycle=256 seed=00000000 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=00000001 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=00004000 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=00008000 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=12345678 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=80008000 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=ffffffff distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=7afb9e4d distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=31cdab48 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=70275607 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=01641bba distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=e6ba77d1 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=f30d4efc distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=98305e2b distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=6e9bdd8e distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=977dc795 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=88e473f0 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=88aa768f distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=ac4af2a2 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=8abbd199 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=956c8e24 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=f5188333 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=42eeeef6 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=2bcd19dd distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=b4bc5198 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=6a59a817 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=c634a68a distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=8af06461 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=e01bb24c distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=104d493b distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=024c2d5e distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=228eb525 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=8a77e440 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=53b70a9f distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=747cd772 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=eebf5029 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=6a175b74 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=dc62d043 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=22f938c6 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=db0bb96d distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=238dcbe8 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=7388be27 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=27f3255a distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=ca73b4f1 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=49f0299c distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=be71384b distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=83efb12e distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=bdb146b5 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=6848a890 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=f158e2af distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=0b5b3042 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=dbbcb2b9 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=084abcc4 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=de94a153 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=835d3696 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=60907cfd distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=ea471a38 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=05f59837 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=41ec982a distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=b62d6981 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=e25fb4ec distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=886d2b5b distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=e52368fe distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=3bde7c45 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=0efbc0e0 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=23f0febf distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=f5d2fd12 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=7fbcf949 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=5c7bb214 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=9b9ef663 distinct=16 predicted=16
M7D_ACTUAL cycle=256 seed=8957e866 distinct=16 predicted=16
M7D_ACTUAL cycle=255 seed=00000000 distinct=1530 predicted=1530
M7D_ACTUAL cycle=255 seed=00000001 distinct=1720 predicted=1720
M7D_ACTUAL cycle=255 seed=00004000 distinct=1530 predicted=1530
M7D_ACTUAL cycle=255 seed=00008000 distinct=1530 predicted=1530
M7D_ACTUAL cycle=255 seed=12345678 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=80008000 distinct=1530 predicted=1530
M7D_ACTUAL cycle=255 seed=ffffffff distinct=1722 predicted=1722
M7D_ACTUAL cycle=255 seed=7afb9e4d distinct=2304 predicted=2304
M7D_ACTUAL cycle=255 seed=31cdab48 distinct=2948 predicted=2948
M7D_ACTUAL cycle=255 seed=70275607 distinct=2740 predicted=2740
M7D_ACTUAL cycle=255 seed=01641bba distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=e6ba77d1 distinct=2268 predicted=2268
M7D_ACTUAL cycle=255 seed=f30d4efc distinct=1982 predicted=1982
M7D_ACTUAL cycle=255 seed=98305e2b distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=6e9bdd8e distinct=2640 predicted=2640
M7D_ACTUAL cycle=255 seed=977dc795 distinct=3050 predicted=3050
M7D_ACTUAL cycle=255 seed=88e473f0 distinct=2286 predicted=2286
M7D_ACTUAL cycle=255 seed=88aa768f distinct=2128 predicted=2128
M7D_ACTUAL cycle=255 seed=ac4af2a2 distinct=2432 predicted=2432
M7D_ACTUAL cycle=255 seed=8abbd199 distinct=2952 predicted=2952
M7D_ACTUAL cycle=255 seed=956c8e24 distinct=1632 predicted=1632
M7D_ACTUAL cycle=255 seed=f5188333 distinct=2514 predicted=2514
M7D_ACTUAL cycle=255 seed=42eeeef6 distinct=2882 predicted=2882
M7D_ACTUAL cycle=255 seed=2bcd19dd distinct=2132 predicted=2132
M7D_ACTUAL cycle=255 seed=b4bc5198 distinct=2760 predicted=2760
M7D_ACTUAL cycle=255 seed=6a59a817 distinct=2346 predicted=2346
M7D_ACTUAL cycle=255 seed=c634a68a distinct=2914 predicted=2914
M7D_ACTUAL cycle=255 seed=8af06461 distinct=2180 predicted=2180
M7D_ACTUAL cycle=255 seed=e01bb24c distinct=2368 predicted=2368
M7D_ACTUAL cycle=255 seed=104d493b distinct=2894 predicted=2894
M7D_ACTUAL cycle=255 seed=024c2d5e distinct=2676 predicted=2676
M7D_ACTUAL cycle=255 seed=228eb525 distinct=2526 predicted=2526
M7D_ACTUAL cycle=255 seed=8a77e440 distinct=2762 predicted=2762
M7D_ACTUAL cycle=255 seed=53b70a9f distinct=1714 predicted=1714
M7D_ACTUAL cycle=255 seed=747cd772 distinct=2532 predicted=2532
M7D_ACTUAL cycle=255 seed=eebf5029 distinct=2204 predicted=2204
M7D_ACTUAL cycle=255 seed=6a175b74 distinct=2146 predicted=2146
M7D_ACTUAL cycle=255 seed=dc62d043 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=22f938c6 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=db0bb96d distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=238dcbe8 distinct=2828 predicted=2828
M7D_ACTUAL cycle=255 seed=7388be27 distinct=1878 predicted=1878
M7D_ACTUAL cycle=255 seed=27f3255a distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=ca73b4f1 distinct=2286 predicted=2286
M7D_ACTUAL cycle=255 seed=49f0299c distinct=3012 predicted=3012
M7D_ACTUAL cycle=255 seed=be71384b distinct=2034 predicted=2034
M7D_ACTUAL cycle=255 seed=83efb12e distinct=2140 predicted=2140
M7D_ACTUAL cycle=255 seed=bdb146b5 distinct=2226 predicted=2226
M7D_ACTUAL cycle=255 seed=6848a890 distinct=2150 predicted=2150
M7D_ACTUAL cycle=255 seed=f158e2af distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=0b5b3042 distinct=2220 predicted=2220
M7D_ACTUAL cycle=255 seed=dbbcb2b9 distinct=2736 predicted=2736
M7D_ACTUAL cycle=255 seed=084abcc4 distinct=2920 predicted=2920
M7D_ACTUAL cycle=255 seed=de94a153 distinct=2876 predicted=2876
M7D_ACTUAL cycle=255 seed=835d3696 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=60907cfd distinct=1532 predicted=1532
M7D_ACTUAL cycle=255 seed=ea471a38 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=05f59837 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=41ec982a distinct=2202 predicted=2202
M7D_ACTUAL cycle=255 seed=b62d6981 distinct=1946 predicted=1946
M7D_ACTUAL cycle=255 seed=e25fb4ec distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=886d2b5b distinct=2486 predicted=2486
M7D_ACTUAL cycle=255 seed=e52368fe distinct=1594 predicted=1594
M7D_ACTUAL cycle=255 seed=3bde7c45 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=0efbc0e0 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=23f0febf distinct=1580 predicted=1580
M7D_ACTUAL cycle=255 seed=f5d2fd12 distinct=1608 predicted=1608
M7D_ACTUAL cycle=255 seed=7fbcf949 distinct=2608 predicted=2608
M7D_ACTUAL cycle=255 seed=5c7bb214 distinct=3060 predicted=3060
M7D_ACTUAL cycle=255 seed=9b9ef663 distinct=1904 predicted=1904
M7D_ACTUAL cycle=255 seed=8957e866 distinct=1990 predicted=1990
M7D_TEST_SEEDS=71
M7D_DIRECT_EMISSION_CHECKS=291952
ok
test vision_m7d_complete_shifted_temporal_distribution ... M7D_SHIFTED_ORBIT_CLASSES=524288
M7D_SHIFTED_DIVERSITY_BINS=766
M7D_SHIFTED_DIVERSITY_SUM=1304686080
M7D_SHIFTED_SEEDS_PER_CLASS=8192
M7D_SHIFTED_TOTAL_SEEDS=4294967296
M7D_TEMPORAL_HIST distinct=1530 classes=256 seeds=2097152
M7D_TEMPORAL_HIST distinct=1532 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1534 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1536 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1538 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1540 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1542 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1544 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1546 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1548 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1550 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1552 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1554 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1556 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1558 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1560 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1562 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1564 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1566 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1568 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1570 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1572 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1574 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1576 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1578 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1580 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1582 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1584 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1586 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1588 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1590 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1592 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1594 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1596 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1598 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1600 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1602 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1604 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1606 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1608 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1610 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1612 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1614 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1616 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1618 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1620 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1622 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1624 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1626 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1628 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1630 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1632 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1634 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1636 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1638 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1640 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1642 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1644 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1646 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1648 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1650 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1652 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1654 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1656 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1658 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1660 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1662 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1664 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1666 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1668 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1670 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1672 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1674 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1676 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1678 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1680 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1682 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1684 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1686 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1688 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1690 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1692 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1694 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1696 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1698 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1700 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1702 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1704 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1706 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1708 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1710 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1712 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1714 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1716 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1718 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1720 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1722 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1724 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1726 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1728 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1730 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1732 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1734 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1736 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1738 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1740 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1742 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1744 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1746 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1748 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1750 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1752 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1754 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1756 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1758 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1760 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1762 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1764 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1766 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1768 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1770 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1772 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1774 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1776 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1778 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1780 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1782 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1784 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1786 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1788 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1790 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1792 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1794 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1796 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1798 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1800 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1802 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1804 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1806 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1808 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1810 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1812 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1814 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1816 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1818 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1820 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1822 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1824 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1826 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1828 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1830 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1832 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1834 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1836 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1838 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1840 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1842 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1844 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1846 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1848 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1850 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1852 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1854 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1856 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1858 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1860 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1862 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1864 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1866 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1868 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1870 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1872 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1874 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1876 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1878 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1880 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1882 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1884 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1886 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1888 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1890 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1892 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1894 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1896 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1898 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1900 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1902 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1904 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1906 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1908 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1910 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1912 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1914 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1916 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1918 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1920 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1922 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1924 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1926 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1928 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1930 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1932 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1934 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1936 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1938 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1940 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1942 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1944 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1946 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1948 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1950 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1952 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1954 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1956 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1958 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1960 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1962 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1964 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1966 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1968 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1970 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1972 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1974 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1976 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1978 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1980 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1982 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1984 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1986 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1988 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1990 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1992 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1994 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1996 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=1998 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2000 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2002 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2004 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2006 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2008 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2010 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2012 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2014 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2016 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2018 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2020 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2022 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2024 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2026 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2028 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2030 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2032 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2034 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2036 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2038 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2040 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2042 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2044 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2046 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2048 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2050 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2052 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2054 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2056 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2058 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2060 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2062 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2064 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2066 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2068 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2070 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2072 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2074 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2076 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2078 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2080 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2082 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2084 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2086 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2088 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2090 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2092 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2094 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2096 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2098 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2100 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2102 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2104 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2106 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2108 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2110 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2112 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2114 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2116 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2118 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2120 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2122 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2124 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2126 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2128 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2130 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2132 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2134 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2136 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2138 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2140 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2142 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2144 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2146 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2148 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2150 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2152 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2154 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2156 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2158 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2160 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2162 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2164 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2166 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2168 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2170 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2172 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2174 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2176 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2178 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2180 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2182 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2184 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2186 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2188 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2190 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2192 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2194 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2196 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2198 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2200 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2202 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2204 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2206 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2208 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2210 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2212 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2214 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2216 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2218 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2220 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2222 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2224 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2226 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2228 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2230 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2232 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2234 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2236 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2238 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2240 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2242 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2244 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2246 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2248 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2250 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2252 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2254 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2256 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2258 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2260 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2262 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2264 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2266 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2268 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2270 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2272 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2274 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2276 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2278 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2280 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2282 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2284 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2286 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2288 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2290 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2292 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2294 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2296 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2298 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2300 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2302 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2304 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2306 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2308 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2310 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2312 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2314 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2316 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2318 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2320 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2322 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2324 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2326 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2328 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2330 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2332 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2334 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2336 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2338 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2340 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2342 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2344 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2346 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2348 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2350 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2352 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2354 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2356 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2358 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2360 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2362 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2364 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2366 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2368 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2370 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2372 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2374 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2376 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2378 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2380 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2382 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2384 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2386 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2388 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2390 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2392 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2394 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2396 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2398 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2400 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2402 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2404 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2406 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2408 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2410 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2412 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2414 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2416 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2418 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2420 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2422 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2424 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2426 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2428 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2430 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2432 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2434 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2436 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2438 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2440 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2442 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2444 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2446 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2448 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2450 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2452 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2454 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2456 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2458 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2460 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2462 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2464 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2466 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2468 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2470 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2472 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2474 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2476 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2478 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2480 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2482 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2484 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2486 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2488 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2490 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2492 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2494 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2496 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2498 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2500 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2502 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2504 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2506 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2508 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2510 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2512 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2514 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2516 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2518 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2520 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2522 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2524 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2526 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2528 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2530 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2532 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2534 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2536 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2538 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2540 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2542 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2544 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2546 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2548 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2550 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2552 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2554 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2556 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2558 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2560 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2562 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2564 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2566 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2568 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2570 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2572 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2574 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2576 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2578 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2580 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2582 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2584 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2586 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2588 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2590 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2592 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2594 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2596 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2598 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2600 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2602 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2604 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2606 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2608 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2610 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2612 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2614 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2616 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2618 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2620 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2622 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2624 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2626 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2628 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2630 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2632 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2634 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2636 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2638 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2640 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2642 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2644 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2646 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2648 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2650 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2652 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2654 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2656 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2658 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2660 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2662 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2664 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2666 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2668 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2670 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2672 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2674 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2676 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2678 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2680 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2682 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2684 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2686 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2688 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2690 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2692 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2694 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2696 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2698 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2700 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2702 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2704 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2706 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2708 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2710 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2712 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2714 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2716 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2718 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2720 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2722 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2724 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2726 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2728 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2730 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2732 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2734 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2736 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2738 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2740 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2742 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2744 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2746 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2748 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2750 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2752 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2754 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2756 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2758 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2760 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2762 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2764 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2766 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2768 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2770 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2772 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2774 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2776 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2778 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2780 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2782 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2784 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2786 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2788 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2790 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2792 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2794 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2796 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2798 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2800 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2802 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2804 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2806 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2808 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2810 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2812 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2814 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2816 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2818 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2820 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2822 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2824 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2826 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2828 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2830 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2832 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2834 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2836 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2838 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2840 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2842 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2844 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2846 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2848 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2850 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2852 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2854 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2856 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2858 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2860 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2862 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2864 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2866 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2868 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2870 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2872 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2874 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2876 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2878 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2880 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2882 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2884 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2886 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2888 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2890 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2892 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2894 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2896 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2898 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2900 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2902 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2904 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2906 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2908 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2910 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2912 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2914 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2916 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2918 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2920 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2922 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2924 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2926 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2928 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2930 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2932 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2934 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2936 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2938 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2940 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2942 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2944 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2946 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2948 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2950 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2952 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2954 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2956 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2958 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2960 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2962 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2964 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2966 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2968 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2970 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2972 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2974 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2976 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2978 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2980 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2982 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2984 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2986 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2988 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2990 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2992 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2994 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2996 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=2998 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3000 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3002 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3004 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3006 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3008 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3010 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3012 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3014 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3016 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3018 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3020 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3022 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3024 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3026 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3028 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3030 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3032 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3034 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3036 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3038 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3040 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3042 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3044 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3046 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3048 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3050 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3052 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3054 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3056 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3058 classes=512 seeds=4194304
M7D_TEMPORAL_HIST distinct=3060 classes=132864 seeds=1088421888
ok
test vision_m7d_exact_pointwise_seed_multiplicity ... M7D_POINTWISE tick=255 pairs=2340900 seeds=4294967296
M7D_MULTIPLICITY tick=255 seeds_per_pair=1764 pairs=64516
M7D_MULTIPLICITY tick=255 seeds_per_pair=1806 pairs=648208
M7D_MULTIPLICITY tick=255 seeds_per_pair=1848 pairs=814088
M7D_MULTIPLICITY tick=255 seeds_per_pair=1850 pairs=814088
M7D_POINTWISE tick=256 pairs=2340900 seeds=4294967296
M7D_MULTIPLICITY tick=256 seeds_per_pair=1764 pairs=64516
M7D_MULTIPLICITY tick=256 seeds_per_pair=1806 pairs=648208
M7D_MULTIPLICITY tick=256 seeds_per_pair=1848 pairs=814088
M7D_MULTIPLICITY tick=256 seeds_per_pair=1850 pairs=814088
M7D_POINTWISE tick=18446744073709551615 pairs=2340900 seeds=4294967296
M7D_MULTIPLICITY tick=18446744073709551615 seeds_per_pair=1764 pairs=64516
M7D_MULTIPLICITY tick=18446744073709551615 seeds_per_pair=1806 pairs=648208
M7D_MULTIPLICITY tick=18446744073709551615 seeds_per_pair=1848 pairs=814088
M7D_MULTIPLICITY tick=18446744073709551615 seeds_per_pair=1850 pairs=814088
ok
test vision_m7d_exact_surface_alphabet ... M7D_SURFACE_CHECKS=8454144
M7D_BRIGHTNESS_LEVELS=128
M7D_SURFACE_COLORS=147072
ok

test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.57s
```

## B.5 Initial reporting failure (resolved)

The following error occurred AFTER all four M7d tests passed. Do not rerun the faulty script.

```text
=== EXTRACT TEMPORAL DISTRIBUTION ===

=== HISTOGRAM ACCOUNTING ===
awk: syntax error at source line 2
 context is
                if ( >>> 
 <<< 
awk: illegal statement at source line 2
awk: illegal statement at source line 2
```

## B.6 Corrected M7d verification and complete final acceptance

Source: `Pasted text(20261213-204509).txt`, selected lines 15–36, 2502–2567 and 2595–2628. This supersedes the prior reporting failure.

```text
=== M7D RELEASE RESULT ===
test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.57s

=== SOURCE INTEGRITY ===
crates/k8dnz-core/tests/vision_wave_alphabet.rs: OK
crates/k8dnz-core/src/vision/mod.rs: OK
crates/k8dnz-core/src/vision/wave_field.rs: OK
crates/k8dnz-core/src/vision/wave_field_tests.rs: OK
crates/k8dnz-core/tests/vision_wave_field.rs: OK
crates/k8dnz-core/tests/vision_field_wave_math.rs: OK

=== EXTRACT TEMPORAL DISTRIBUTION ===

=== VERIFY COMPLETE HISTOGRAM ===
BINS=766
CLASSES=524288
SEEDS=4294967296
DIVERSITY_SUM=1304686080
HISTOGRAM_VERIFIED=true

=== M7D SOURCE FINGERPRINT ===
dae54901c2d5b53a25579fedeacbe67ddc3362c615bcf99a3507659717b932b5  crates/k8dnz-core/tests/vision_wave_alphabet.rs
     Running tests/vision_bench.rs (target/debug/deps/vision_bench-d937fc51ab26e37f)

running 1 test
test vision_m6_benchmark ... ignored, explicit release-mode benchmark

test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/vision_cycle.rs (target/debug/deps/vision_cycle-3a8e3095468e4391)

running 8 tests
test geometry_preserves_exact_fractional_sections ... ok
test equal_local_phases_at_tick_96_do_not_release ... ok
test equal_local_phases_at_tick_32_do_not_release ... ok
test half_turn_seed_swaps_colors_without_changing_timing ... ok
test reference_cycle_matches_every_free_and_climb_position ... ok
test replay_is_exact_and_seed_does_not_change_motion ... ok
test emission_colors_match_independent_surface_samples ... ok
test seventeen_cycles_preserve_motion_and_field_period ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/vision_field_characterization.rs (target/debug/deps/vision_field_characterization-c2c43f9f7399bf15)

running 6 tests
test vision_field_reference_climb_brightness ... ok
test vision_field_height_alias ... ok
test vision_field_antipodal_temporal_symmetry ... ok
test vision_field_phase_time_seed_equivalence ... ok
test vision_field_exact_temporal_coverage ... ok
test vision_field_exact_surface_alphabet ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.62s

     Running tests/vision_field_wave_math.rs (target/debug/deps/vision_field_wave_math-fcaf9c40e4a1f681)

running 7 tests
test vision_m7b_reference_and_negative_controls ... ok
test vision_m7b_reduced_lattice_kernel ... ok
test vision_m7b_integer_decomposition ... ok
test vision_m7b_triangle_symmetry ... ok
test vision_m7b_authorized_timing_and_periods ... ok
test vision_m7b_exact_sequence_capacity ... ok
test vision_m7b_full_rank_pair_witnesses ... ok

test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.54s

     Running tests/vision_wave_alphabet.rs (target/debug/deps/vision_wave_alphabet-50b78916d0cad7b6)

running 4 tests
test vision_m7d_actual_emissions_match_temporal_prediction ... ok
test vision_m7d_complete_shifted_temporal_distribution ... ok
test vision_m7d_exact_pointwise_seed_multiplicity ... ok
test vision_m7d_exact_surface_alphabet ... ok

test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.02s

     Running tests/vision_wave_field.rs (target/debug/deps/vision_wave_field-c2db5bf594fa8c2b)

running 5 tests
test vision_m7c_kernel_and_temporal_period ... ok
test vision_m7c_zero_differential_matches_reference ... ok
test vision_m7c_sequential_and_direct_agree ... ok
test vision_m7c_independent_surface_oracle ... ok
test vision_m7c_full_alphabet_through_public_api ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.51s
=== WORKSPACE TOTALS ===
PASSED=376
FAILED=0
IGNORED=1

=== FINAL SOURCE INTEGRITY ===
crates/k8dnz-core/tests/vision_wave_alphabet.rs: OK
crates/k8dnz-core/src/vision/mod.rs: OK
crates/k8dnz-core/src/vision/wave_field.rs: OK
crates/k8dnz-core/src/vision/wave_field_tests.rs: OK
crates/k8dnz-core/tests/vision_wave_field.rs: OK
crates/k8dnz-core/tests/vision_field_wave_math.rs: OK

=== PRESERVE M7D EVIDENCE ===
total 408
-rw-r--r--@ 1 mymac  staff    90B Dec 13 14:09 distribution-totals.txt
-rw-r--r--@ 1 mymac  staff    55K Dec 13 14:09 m7d-tests.txt
-rw-r--r--@ 1 mymac  staff   243B Dec 13 14:09 protected-integrity.txt
-rw-r--r--@ 1 mymac  staff   114B Dec 13 14:09 source-sha256.txt
-rw-r--r--@ 1 mymac  staff    13K Dec 13 14:09 temporal-distribution.csv
-rw-r--r--@ 1 mymac  staff   115K Dec 13 14:09 workspace-tests.txt
-rw-r--r--@ 1 mymac  staff    30B Dec 13 14:09 workspace-totals.txt

=== FINAL M7D SUMMARY ===
BINS=766
CLASSES=524288
SEEDS=4294967296
DIVERSITY_SUM=1304686080
HISTOGRAM_VERIFIED=true
PASSED=376
FAILED=0
IGNORED=1

M7d verification complete.
```

---

# Appendix C — Complete previous M7a handoff (historical archive)

**Read this notice before the archived material.** The following is the previous comprehensive session handoff, preserved verbatim from `Pasted text(20261213-191923).txt`. It provides extensive reference derivations, geometry, earlier API contracts, exact benchmark results, descriptor accounting, negative results, historical source fingerprints and implementation history. It predates M7b–M7d. Its instructions to start M7b, its snapshot inventory, its status lines, its proposed M7b tests and its pending regression descriptions are historical, not current next actions. The M7d checkpoint at the beginning of this document governs the next session. Where the earlier handoff reports an M7a evidence directory as temporary or a document status as pending, verify actual preservation before asserting an update.

The original archived heading hierarchy is intentionally unchanged to allow comparison with the earlier notes. Consult the current Parts 1–10 for all current decisions. Do not execute archived installation or repair commands unless a specific need is established against the current source.

---

### BEGIN NOTES - DECEMBER 13 2026 - 13:15 CST

# K8DNZ / The Cadence Algorithm — comprehensive carryover through M7a

**Session close:** December 13, 2026 (Central time)

**Current implementation:** Rust, fixed-frustum reference model `fixed-v1`

**Latest published checkpoint reported by Stevan:** `c984b5a` on `main`, pushed successfully December 12, 2026.

**Latest local verification:** M7a, 358 passing workspace test executions, zero failures, one intentionally ignored release benchmark.

**Next task:** M7b — mathematical design and falsification of richer symmetric/antisymmetric surface-wave families, before changing production behavior.

**Purpose:** Self-contained engineering handoff for the next session. Preserve original vision, accepted computational interpretation, exact mathematics, source contracts, completed work, measured results, negative results, limitations and next decisions. The actual repository is still the authoritative code source.

**Read this document before applying patches.** The earlier December 12 handoff is retained in selected archival sections below, but its next-action instructions and pre-M5 status are superseded by this document.

---

## Navigation

| Part | Contents |
|---|---|
| I | Current status, source authority, workflow, repository map, restart prompt |
| II | Exact reference geometry, timing, field, output vectors and M1–M4 summary |
| III | M5a–M5d joint inversion, capacity, timing representation, sequence rank/unrank, descriptors |
| IV | M6 release results, benchmark methodology, regression fix, published checkpoint |
| V | M7a proofs, characterization tests, repair and latest passing workspace |
| VI | Scientific claims, compression results, historical distinction, information limits |
| VII | Proposed M7b mathematical candidates, proof obligations and test plan |
| VIII | Future research roadmap, evidence preservation, restart commands, acceptance templates |
| IX | Archived detailed M1–M4 mathematical and API reference |
| X | Selected actual terminal output and test inventory |
| XI | Source fingerprints, preparation limitations and final session record |

For the next implementation session, read Parts I, V, VII and VIII first. Consult the other parts for the relevant mathematical or API contract.

---

# Part I — Current state and resumption instructions

## 01. Executive status

K8DNZ is a deterministic, modular codec research project inspired by a personal geometric vision described by Stevan.

The new implementation is deliberately separate from the older Cadence engine and its ARK, Merkle, ApexTrace, lane, timeexp and timemap experiments.

We returned to the geometry and timing instead of trying to optimize the previous compression artifacts.

The user accepted the numerical reconstruction as a useful working interpretation and elected to advance into mathematical research.

The geometry and event law have been made exact.

The reference generator has a closed form and a tractable inverse.

The existing reference field is now mathematically understood, including its full surface alphabet, quantization, phase/time/seed equivalence and antipodal symmetries.

The fixed-v1 generator can reconstruct its own structured outputs exactly from small standalone descriptors.

There is also an exact reversible arbitrary-byte representation, but its current stored form expands input rather than compressing it.

No result yet establishes competitive independent-file compression with the reconstructed mechanism.

The next phase investigates the color field, not the orbital mechanics or legacy compression infrastructure.

The key research question is whether additional genuinely independent structure in one shared surface field can enlarge the reachable sequence families while preserving tractable inversion and affordable description costs.

## 02. Immediate state at session close

| Item | Status |
|---|---|
| P1–P3 | Implemented, accepted and verified |
| P4 renderer | Deferred by user; not implemented |
| M1 exact contact | Verified |
| M2 closed form | Verified |
| M3 periods | Verified |
| M4 individual inverse | Verified |
| M5a joint inverse/capacity | Verified |
| M5b timing representation | Verified |
| M5c sequence rank/unrank | Verified |
| M5d descriptor/CLI/ledger | Verified |
| M6a release benchmarks | Verified |
| M6a.1 doctest repair/full regression | Verified |
| M6b consolidated specification | Written and committed |
| M7a field characterization | Verified locally |
| M7b wave mathematics | Next, not implemented |
| M7c experimental field | Future, not implemented |
| M7d exact alphabet | Future |
| M7e sequence capacity and period | Future |
| M7f inverse | Future |
| M7g comparison | Future |

There is no known blocking test failure at the latest local checkpoint.

The documentation status line in `docs/vision-field-m7a.md` still read `Status: Mathematical specification; regression pending` before the final workspace run.

Update that line after preserving the evidence if it has not already been changed.

The final M7a evidence directory exists in the reported terminal session; persistence under `/tmp` is not guaranteed after a reboot or cleanup.

M7a files were created after the reported `c984b5a` commit. No subsequent commit or push is established by the supplied messages.

Do not claim that M7a is published until the user confirms that fact.

Do not issue Git commands as part of the next patch unless the user specifically requests them; the user manages Git manually.

## 03. Latest evidence at a glance

| Measurement | Verified result |
|---|---:|
| Full workspace passed after M6a.1 | 352 |
| Full workspace passed after M7a | 358 |
| Full workspace failed after M7a | 0 |
| Full workspace ignored after M7a | 1 |
| M7a isolated tests | 6/6 |
| M7a isolated test runtime | 1.24 s |
| M7a suite runtime inside full workspace | 0.62 s |
| M7a surface brightness levels | 128 |
| M7a surface pairs | 147,072 |
| M7a distinct boundaries | 147,072 |
| M7a boundary probes | 441,216 |
| M7a temporal coverage samples | 524,288 |
| M7a coordinate equivalences | 73,728 |
| M7a symmetry test states | 3,840 |
| M7a height-alias pairs | 768 |
| Top-rim native pair alphabet | 1,530 |
| Fixed-v1 native full sequence family | 12,240 |
| Shifted diagnostic full sequence family | 3,133,440 |
| Fixed native descriptor, 4,096 pairs | 15 bytes |
| Shifted native descriptor, 4,096 pairs | 16 bytes |
| Timing descriptor, arbitrary 4,096 bytes | 6,156 bytes |
| New external dependencies in reconstruction | None reported |

The test count is the sum of Cargo test executions across targets, not a count of independent mathematical theorems or unique test functions.

The one ignored test is `vision_m6_benchmark`, intentionally run separately in release mode.

The earlier standalone benchmark did run and pass; its ignored status in the ordinary workspace does not mean it failed.

## 04. Source authority and provenance

Use the following priority order:

1. The user's most recent explicit description or correction to the vision.
2. The user's current project constraints and decisions.
3. The actual current local source tree and terminal output.
4. The December 11 updated fixed-frustum build plan.
5. The verified reference mathematics and evidence records.
6. Earlier carryover notes as historical technical context.
7. Earlier README, BLUEPRINT, NOTES, NOTES2 and TODO2 as evidence about prior experiments, not current instructions.

The repository remains the source of truth; no assistant-provided code block is proof that the exact bytes were installed.

The latest source bundle supplied in this conversation is generated at `2026-12-13T03:44:31Z`, lists 251 files and predates M5–M7a.

The two available names `codebundle.md` and `codebundle(2).md` were byte-compared during this handoff and are identical.

They include M1–M4 but not `capacity.rs`, `representation.rs`, `sequence.rs`, `descriptor.rs`, `vision_repr.rs`, `vision_bench.rs` or the M7a integration suite.

Those later implementations are supported by the supplied patch history, compiler/test logs, commit listing, and known interfaces. Their exact current source text must be checked against a fresh bundle.

Do not reconstruct or overwrite the new files from this old bundle.

Do not assume the M6b documentation content has been freshly read from the local checkout; the user reported its saved hash and successful commit.

The current notes contain new mathematical proposals for M7b, explicitly marked proposed; they do not assert any M7b implementation or test pass.

### Primary source inventory

| Source | Role |
|---|---|
| `VISUAL.jpeg` | Original spatial reference, combines moments |
| `UPDATED_BUILDPLAN.MD` / `(2)` | December 11 fixed-frustum plan |
| `Pasted text(7).txt` | Previous comprehensive carryover through M4 |
| `codebundle.md` / `(2)` | Last source snapshot supplied here, post-M4 |
| `Pasted text(8).txt` | M5a terminal evidence |
| `Pasted text(9).txt` | M5b terminal evidence |
| `Pasted text(10).txt` | M5c terminal evidence |
| `Pasted text(20261213-043446).txt` | M5d terminal evidence |
| `Pasted text(20261213-045247).txt` | M6a terminal evidence, including initial doctest failure |
| `Pasted text(20261213-045801).txt` | M6a.1 corrected workspace evidence |
| User's commit and push transcript | `c984b5a`, M6b preservation |
| User's M7a isolated transcript | Successful repair and six tests |
| `Pasted text(20261213-184043).txt` | Latest full workspace regression, 358 pass |
| `README.md` | Historical law-program claims |
| `BLUEPRINT.MD` | Historical Genesis goal and compression doctrine |
| `NOTES.MD` / `NOTES2.MD` / `TODO2.MD` | Historical design and time experiments |

The supplied M6a source and evidence are not a cross-platform replication.

Do not use internet search to replace private source files or user-provided evidence.

## 05. User workflow and non-negotiable engineering rules

- Repository root: `/Users/mymac/Desktop/K8DNZ`.
- Development environment: local macOS Terminal and VS Code.
- Use Rust for implementation.
- No Python for this project.
- Use Bash for terminal scripts; no comments in Bash blocks intended to be pasted into Terminal.
- Make small, reviewable patches.
- State whether a path is new or an existing file being modified.
- Prefer complete paste-ready file contents for source changes.
- Distinguish shell commands from file contents unmistakably.
- Use a fail-fast subshell or a Bash heredoc, not `set -e` in the interactive Zsh parent.
- No Git/GitHub commands unless the user requests them.
- Never delete or overwrite existing work without clear justification and a safe backup.
- Never reset golden outputs to hide regressions.
- Unset `UPDATE_GOLDENS` when running verification.
- Format only changed/new source files, not the whole legacy workspace by default.
- Preserve existing public APIs and legacy data formats.
- Do not add new dependencies for simple exact arithmetic.
- Do not pull a target corpus into the generator or decoder.
- No floats, radians, pi, wall-clock time or platform-dependent color conversion in core logic.
- Visualization may use configurable pi/tau; it must not feed back into core results.
- Use modular arithmetic for angular wrap; use checked arithmetic for clock and size overflow.
- Preserve exact position continuity at transfer.
- Preserve opposite sides and shared height through the climb.
- Do not introduce per-dot fields masquerading as a shared frustum.
- Do not authorize extra emissions merely to obtain a larger alphabet.
- Do not treat native procedural data compression as independent-file compression.
- Record actual output sizes, all descriptor costs, and exact reconstruction hashes.
- Report failed or negative experiments.

### Installation convention learned from M7a

When supplying a `cat > path <<'EOF'` command, explicitly tell the user that the entire block belongs in Terminal.

If supplying only Rust source, explicitly tell the user to paste that source into the named `.rs` file.

Do not mix the two workflows ambiguously.

A literal `cd /Users/...` or `cat > ... <<'EOF'` in a Rust source file is not a Rust syntax defect in the intended implementation; it indicates that a wrapper was pasted into the wrong location.

The M7a failure was exactly this situation and was repaired without changing the math.

## 06. Suggested prompt for the next session

> Resume K8DNZ from `K8DNZ_CARRYOVER_2026-12-13.md`, the latest codebundle and the updated fixed-frustum build plan. P1–P3 and M1–M7a are verified, 358 workspace test executions pass with zero failures and one intentionally ignored benchmark. The last reported published commit is `c984b5a`; M7a is locally verified and may still need evidence preservation and a manual commit. Preserve fixed-v1, its motion, color field, golden bytes, descriptors and all legacy work. Do not use Python or issue Git commands unless explicitly requested. Begin M7b by developing and falsifying the mathematics of more expressive shared-surface symmetric/antisymmetric waves, not by resuming ARK, ApexTrace, timeexp or compression optimization. Review the fresh source before proposing a patch; no new model is yet selected or implemented. Use exact fixed-point integer turns, complete paste-ready files, comment-free Bash, independent oracle tests and honest accounting. Distinguish verified results from mathematical deductions and candidate designs. Do not imply that arbitrary-file compression has been achieved. The dedicated renderer remains deferred.

## 07. Current repository map

The following map is reconstructed from the pre-M5 bundle plus the later successful commit listing and M7a test output.

It is a navigation map, not a byte-for-byte source manifest.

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
            capacity.rs
            representation.rs
            sequence.rs
            descriptor.rs
      tests/
        vision_cycle.rs
        vision_bench.rs
        vision_field_characterization.rs
        cadence_ticks_stable.rs
        golden_stream.rs
    k8dnz-cli/
      src/bin/
        vision.rs
        vision_repr.rs
      tests/
        vision_cli.rs
    k8dnz-apextrace/
      ... legacy preserved ...
  docs/
    UPDATED_BUILDPLAN.MD
    vision-v1.md
    vision-math-v1.md
    vision-field-m7a.md
    vision-evidence-v1/
      environment.txt
      benchmark.txt
      workspace-tests.txt
  scripts/
    make_codebundle.sh
```

### Ownership of the new modules

| Module | Responsibility |
|---|---|
| recipe | Immutable reference parameters and validation |
| dynamics | Sequential state machine, timing, gate, handoff, climb, reset |
| field | Pure deterministic RGB sampler |
| emission | Sample both positions at a valid landing, A before C |
| alignment | Linear congruence solver and simultaneous contact |
| closed_form | Direct state/event queries without stepping |
| period | Sampled recurrence and multiplicity reports |
| inverse | Rank/pair conversion and individual inverse |
| capacity | Exact joint seed sets and counts |
| representation | Byte/rank mapping, canonical timing addresses, K8T1 |
| sequence | Canonical rank/unrank of native sequence families |
| descriptor | K8S1/K8T1 framing, exact ledger and bounded decode |
| vision binary | Simulation and inspectable trace |
| vision_repr binary | Standalone descriptor encode/decode/inspect |
| vision_bench | Explicit release benchmark, independent comparisons |
| vision_field_characterization | M7a field mathematics boundary and coverage checks |

Keep the baseline `vision::field::color_at` and `VisionMachine` behavior stable.

A future experimental field should be separately identifiable and not silently alter the existing serialized meaning of recipe IDs 0 and 1.

The best architecture for M7c is not yet committed; decide after M7b mathematics and a fresh source review.

---

# Part II — Mathematical baseline (current consolidated summary)

## 08. Notation and model choices

| Symbol | Definition |
|---|---|
| Q | 2^32 = 4,294,967,296 raw units per turn |
| H | Q/2 = 2,147,483,648 |
| U | Q/256 = 16,777,216 |
| r | Lower radius = 128 |
| R | Upper radius = 256 |
| Z | Frustum height = 640 |
| N | Climb steps = 128 |
| j | Completed climb steps, 0 through N |
| p | Local surface phase, u32 |
| t | Absolute tick, checked u64 |
| s | Initial hue seed, u32 |
| T | Mechanical cycle length in ticks, if emitting |
| P | Sampled hue period in emissions |
| K | Upper pair alphabet = 1,530 |
| W | 5Q/4096 = 5,242,880 raw hue units/tick |
| g | Q/P, sampled lattice step magnitude |

The actual angle domain is the ring Z/QZ, not floating-point radians.

The geometry is fixed in space; the apparent increase in radius during ascent results from the fixed larger cross-sections at higher j.

Use `u128` for wide intermediate products when required.

The numerical choices r, R, Z, rates, starting phases, exact contact, reset and field formula are provisional engineering choices accepted for the reference model, not independently measured physical facts from the original account.

The new mechanics distinguish equality of local angular phases from simultaneous world-space contact.

### Free orbit

A(n) = A0 + n*vA mod Q.

C(n) = C0 - n*vC mod Q.

Reference A0=H, C0=0, vA=5U, vC=7U.

Reference lower gate is A=0 and C=H at the same positive tick.

Each congruence requires n=128 modulo 256.

At n=32 and n=96 the local phases agree but both contacts are false.

At n=0 the dots are outward; neither is at the appropriate transfer point.

At n=128 the correct contacts hold.

### Transfer

Centers of A,B,C on x-axis: -2r, 0, +2r.

A's right edge and B's left edge are the same position x=-r.

C's left edge and B's right edge are the same position x=+r.

Transfer A=0 on its original ring into L=H on B.

Transfer C=H on its original ring into L+H=0 on B.

The changed angle origin is not a physical teleportation.

There is no additional time tick for transfer.

Velocity changes are instantaneous in this model; no force or acceleration law has been inferred.

### Lockstep

L(j)=H+j*vL mod Q.

C phase=L(j)+H mod Q.

Reference vL=3U, N=128.

Both advance in tandem for 1.5 turns and reach upper rim L=0, C=H.

Exact section radius numerator = r*(N-j)+R*j.

Exact height numerator = Z*j.

Common denominator = N.

For reference, radius=128+j, height=5j.

At j=N authorize only L=0 or L=H.

Equivalent condition: N*vL=0 modulo H.

An invalid landing terminates the attempt without output; no extra in-place rotation rescues it.

### Cycle and reset

At a successful landing, capture terminal tick, both phases and both colors before resetting.

A is always the first sample, including swapped spatial orientation.

No extra tick for the emission or reset.

Next cycle starts with original free phases, global clock and seed preserved.

Fixed T=128+128=256 ticks.

The shifted diagnostic initializes A0=H+vA and C0=0-vC, so first contact is at 127 and T=255.

The shifted diagnostic still samples the same field and lands on the same upper diameter.

Changing only A's initial phase in that direction makes the exact contacts incompatible.

### Independent field formula

D(j,N)=floor(Q*j/(4*N)).

B(j,N)=128+floor(127*j/N).

h=(p+D(j,N)+W*(t mod4096)+s) mod Q.

b=B(j,N).

sector=floor(6h/Q).

fraction=6h mod Q.

up=floor(b*fraction/Q).

down=b-up.

| Sector | RGB |
|---|---|
| 0 | b,up,0 |
| 1 | down,b,0 |
| 2 | 0,b,up |
| 3 | 0,down,b |
| 4 | up,0,b |
| 5 | b,0,down |

Reject N=0 or j>N.

Color depends on current position and time, not on accumulated travel or dot identity.

Sampling both locations on this one field is essential.

Antipodal points share brightness and differ in hue by H.

For every channel, A+C=b.

At top b=255, the second color is determined by the first.

### Reference output examples

| Emission | Tick | A | C |
|---|---:|---|---|
| 1 | 256 | 00 A0 FF | FF 5F 00 |
| 2 | 512 | FF 00 C0 | 00 FF 3F |
| 3 | 768 | E0 FF 00 | 1F 00 FF |
| 4 | 1024 | 00 FF FF | FF 00 00 |
| 17 | 4352 | 00 A0 FF | FF 5F 00 |

Seed zero and seed 42 are in the same fixed-v1 16-pair equivalence cell.

The 96-byte 16-pair reference hash is:

```text
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
```

The shifted seed-zero first pair at tick 255 is `00 A2 FF FF 5D 00`.

A seed shifted by H swaps A/C colors without changing the trajectory.

The same seed and recipe always reproduce the same output, subject to the checked clock domain.

## 09. M1–M4 mathematical bridge

M1 solves simultaneous contact by two linear congruences.

For `a*n=b mod Q`, let d=gcd(a,Q).

No solution exists unless d divides b.

Divide a,b,Q by d; the reduced coefficient is invertible modulo Q/d.

Solve for the residue using the modular inverse.

The two moduli are powers of two.

Their congruences are compatible precisely when residues agree modulo the smaller modulus.

If compatible, use the larger modulus and its residue; zero residue means the first positive solution is that modulus, not tick zero.

M2 computes direct records and emission ticks, using checked multiplication of cycle length and one-based index.

The sequential machine is retained as an independent motion oracle.

A valid recipe can be non-emitting: unreachable contact and an invalid rim landing are different cases.

M3 gives `P=4096/gcd(4096,T)` for sampled hue.

For fixed-v1 P=16; for shifted P=4096.

Each per-seed fixed sequence has 16 distinct pairs; shifted visits all 1,530 ranks with multiplicity 2 or 3.

For supported power-of-two P>1, moving P/2 emission positions shifts hue by H and swaps the ordered pair.

Distinguish recurrence of the hue from recurrence of quantized samples; the code checks RGB period and collisions.

M4 characterizes a canonical upper-rim rank:

`k=floor(K*h/Q)` where K=1530.

The rank interval is `[ceil(kQ/K),ceil((k+1)Q/K))`.

Each rank interval is nonempty and has width 2,807,168 or 2,807,169 raw hues.

There is a bijection between ranks 0..1529 and valid ordered complementary upper-rim RGB pairs.

Invalid color pairs cannot be represented by this field and must not be silently projected to nearest ranks.

At one known emission index, the inverse seed set is the rank interval shifted by the negative of that index's base hue.

The shifted interval may wrap across zero; its raw length remains unchanged.

At a known seed, solve for the emission indices whose sampled lattice points lie in the interval, using modular arithmetic.

M4 returns all matches in one period; repeat by adding periods, subject to absolute clock limits.

Further details, reference vectors, exact public contracts and early verification are in Part IX (archived M4 reference).

---

# Part III — M5 completed mathematical and codec work

## 10. M5a: joint inversion and exact sequence capacity

### Question

For a fixed recipe, is there a single seed that explains an entire set of observed emission pairs?

This is stronger than finding a different seed for each color.

### Exact joint inversion

For each observation (one-based index i, ordered pair y), compute the individual inverse seed interval.

Start with the full raw seed domain `[0,Q)` for an emitting recipe.

Convert a wrapping modular interval to one or two ordinary half-open linear spans.

Intersect those spans with the accumulated feasible set.

An invalid pair clears the feasible set.

Even after the set becomes empty, continue validating later indices so a clock-overflow error is not suppressed by an earlier impossible target.

The final set is empty or one circular arc, represented by at most two sorted linear spans.

The total count of compatible seeds is the sum of span lengths, not the count of grid probes.

The result can return a witness seed without enumerating all seeds.

### Why the intersection has this structure

Every individual color-rank seed interval is strictly shorter than H.

If a nonempty intersection exists, choose a point common to all constraints and unwrap around that point.

Each short interval has a unique connected representation through that point.

The common intersection in that representation is one interval.

The modular image is therefore connected, with at most two spans when split at raw seed zero.

This is a deduction from the interval law, not a universal theorem for arbitrary future fields.

### Exact family capacity

For a nonempty consecutive prefix of length m and sampled period P:

```text
B(m,P) = 1530 * min(m,max(1,P/2))
B(0,P) = 1
```

For an arbitrary finite selection of indices, replace the prefix count with the number of distinct index classes modulo `max(1,P/2)`.

The theorem applies to the fixed-v1 field with the supported power-of-two periods.

Do not automatically generalize it to experimental waves.

### Proof sketch

Let `b_k=ceil(kQ/K)` denote the boundary for rank k.

For emission i with base hue a_i, the seed-domain boundaries are `(b_k-a_i) mod Q`.

The ordered vector of colors changes at these boundaries.

Since K=1530 is even, translating the rank boundary set by H yields the same set.

The sampled hue offsets traverse a P-point uniform lattice.

For P>1, offsets i and i+P/2 translate by H and have the same boundary set.

Other offset classes yield disjoint sets of boundaries.

To see this, write `b_k=kQ/K+e_k` with 0<=e_k<1.

For a collision of translated boundaries, compare the unrounded difference with a lattice multiple g=Q/P.

The nonzero rational discrepancy is at least g/K, which is greater than one raw unit for P<=4096.

The difference of rounding errors has absolute value less than one.

Consequently a collision requires the unrounded difference itself to be a lattice multiple.

Since gcd(K,P)=2 for P>=2 (K has one factor of two), the only such classes are equality or a half-turn shift.

For P=1, there is one class.

Counting distinct translated boundaries gives the stated capacity.

Distinct cells produce distinct ordered observation vectors: the inverse set for each such vector is an intersection of short circular intervals and is connected if nonempty.

A vector cannot reappear in a separated cell with a different vector between them.

This proof avoids enumerating 2^32 seeds.

### Capacity table

| Prefix m | Fixed P=16 | Shifted P=4096 |
|---:|---:|---:|
| 0 | 1 | 1 |
| 1 | 1,530 | 1,530 |
| 2 | 3,060 | 3,060 |
| 3 | 4,590 | 4,590 |
| 4 | 6,120 | 6,120 |
| 5 | 7,650 | 7,650 |
| 6 | 9,180 | 9,180 |
| 7 | 10,710 | 10,710 |
| 8 | 12,240 | 12,240 |
| 16 | 12,240 | 24,480 |
| 128 | 12,240 | 195,840 |
| 1024 | 12,240 | 1,566,720 |
| 2048 | 12,240 | 3,133,440 |
| 4096 | 12,240 | 3,133,440 |

One rank has log2(1530) approximately 10.58 bits of selection capacity; it requires 11 bits in a fixed-width index.

The fixed sequence family saturates at 8 observations: 12,240 possibilities, about 13.58 bits, 14 fixed selector bits.

The shifted sequence family saturates at 2,048 observations: 3,133,440 possibilities, about 21.58 bits, 22 fixed selector bits.

These are distinct output families across all seeds, not serialized lengths or input entropy estimates.

A single seed has only 16 or 4,096 emissions per respective cycle of the sampled hue.

The complete family is far smaller than an unrestricted product of 1,530 possibilities per observation.

### Seed-42 control

Fixed-v1 seed 42, first 16 observed pairs, joint feasible seed span `[0,350897)`.

350,897 raw seeds generate the same observed fixed sequence.

This is not a failure of inversion; it is the exact ambiguity due to quantization.

Canonicalization removes this redundant choice rather than serializing a full seed.

The separate release benchmark uses seed `0x12345678`, which yielded a 350,896-seed fixed cell; this differs by one and is not a contradiction.

### Public API record

Path: `crates/k8dnz-core/src/vision/math/capacity.rs`.

Names below were supplied in the implemented M5a patch; verify exact visibility and method signatures in the updated bundle before editing.

- `SeedConstraint { pub index: NonZeroU64, pub pair: [u8; 6] }`.
- `SeedSpan { pub lo: u64, pub hi: u64 }`.
- `JointSeedReport` exposes `cycle_ticks`, `period`, and a private span vector.
- Report accessors: `spans`, `total_seeds`, `is_reachable`, `contains`, `witness_seed`.
- `joint_seed_intervals(recipe, constraints) -> Result<Option<JointSeedReport>, VisionError>`.
- `prefix_sequence_count(period: NonZeroU64, length: u64) -> Option<u64>`.
- `selected_sequence_count(period, indices: &[NonZeroU64]) -> Option<u64>`.
- `selection_bits(count: u64) -> Option<u32>`.

`None` for joint inversion indicates a non-emitting model; an emitting model with no matching seeds returns a report with empty spans.

Use exact integer bit count: zero possibilities is invalid, one requires zero selection bits, otherwise ceil(log2(count)).

A non-power-of-two or unsupported P>4096 is rejected by capacity helpers.

### Verification

M5a new isolated tests: 14 passed, zero failed.

Vision library targeted tests after patch: 70 passed, one unrelated test filtered.

Reference seed cell and boundary-oracle calculations matched.

The workspace and all later milestones also passed this module's tests.

## 11. M5b: reversible timing representation and its negative result

### Byte alphabet

Define byte b (0..255) as canonical upper pair rank b.

This is one chosen reversible mapping into the 1,530-rank alphabet, not a unique natural interpretation of RGB.

Ranks 256..1529 are not byte symbols in this mode.

Use shifted diagnostic recipe, fixed seed zero and P=4096.

For each byte, compute the earliest matching one-based emission index in one period using the inverse.

Store its zero-based address in [0,4095].

Decode by direct indexed sampling, recover rank, reject non-byte ranks.

All 256 bytes are reachable in this model.

In one complete period there are 686 addresses whose rank belongs to the byte subset; choose the earliest for canonical encoding.

The decoder accepts other valid addresses that yield the same byte; the encoder produces canonical ones.

The schedule is independent random access per byte, not a strictly increasing physical timeline.

Repeated addresses and addresses in decreasing order are valid in this representation.

Do not conflate this with the older first-future-hit SRTM experiment.

### K8T1 timing descriptor

The fixed recipe, seed, schedule mode and mapping are part of the decoder's shared format law.

Layout:

```text
0..4   ASCII K8T1
4..12  input byte count, unsigned u64 little endian
12..   12-bit addresses, packed high-first
```

Pack two addresses a,b as:

```text
byte0 = a >> 4
byte1 = ((a & 15) << 4) | (b >> 8)
byte2 = b & 255
```

For an odd number of addresses, the last low nibble is zero padding.

Reject nonzero padding, invalid header, invalid exact length, integer overflow and invalid decoded symbol.

Stored payload bytes = ceil(12*m/8).

Total bytes = 12 + ceil(12*m/8).

No checksum is stored.

Every nonempty input expands by at least 50% before header cost (and odd-address padding).

An empty input still requires the 12-byte header.

### Crucial negative result: consecutive shared-seed bytes

Could we avoid storing an address for each byte by asking one common seed to generate consecutive byte ranks?

For fixed and shifted recipe with this specific mapping, no ordered two-byte input is reachable in consecutive emissions using one shared seed.

Why: the rank arc 0..255 occupies only 256 of 1,530 ranks.

Between fixed landings the hue shift is 5/16 turns, about 478 rank positions.

Between shifted landings the shift is 1275/4096 turns, about 476 rank positions.

The corresponding circular displacement cannot fit within the byte arc; the wraparound alternative is even farther away.

The exact quantized displacement is one of the neighboring integers, and neither fits the 255-step span.

This rules out this mapping plus consecutive shared seed under these two recipes, not all possible data mappings or future field laws.

Exhaustive verification covered all 65,536 ordered two-byte messages for each of two recipes: 131,072 cases, zero reachable.

This is a useful falsification, not a reason to hide the result.

### Implemented interface

Path: `math/representation.rs` under vision.

Constants:

```text
TIMING_PERIOD = 4096
TIMING_CYCLE_TICKS = 255
TIMING_SEED = 0
TIMING_ADDRESS_BITS = 12
TIMING_HEADER_BYTES = 12
```

`RepresentationError` variants supplied in the patch:

- `Model(VisionError)`
- `ModelMismatch`
- `MissingAddress(u8)`
- `InvalidAddress(u16)`
- `NonBytePair`
- `InvalidHeader`
- `InvalidLength`
- `InvalidPadding`
- `LengthOverflow`

`TimingCodec` contains a direct model and a canonical `[u16;256]` address table.

Methods: `new`, `address_for_byte`, `pair_at_address`, `byte_at_address`, `encode`, `decode`.

Helpers: `byte_to_pair`, `pair_to_byte`, `timing_recipe`, `timing_payload_bytes`, `timing_encoded_bytes`, `fit_shared_seed_bytes`.

`fit_shared_seed_bytes(recipe,input)` returns a joint report or model error rather than pretending every input is reachable.

### Verification and limits

Eight isolated tests passed in 0.56 s.

78 vision library tests then passed.

All 65,536 two-byte messages round-tripped through the timing codec.

131,072 shared-seed consecutive-byte cases had zero reachable sequences.

This proves lossless representability, not compression.

No data-independent argument can make the stored 12-bit addresses smaller than the original bytes without exploiting additional structure or an alternative encoding.

## 12. M5c: canonical sequence selector

### Problem

A seed is not a unique output identifier.

Millions of different raw seeds can share a quantization cell for a single emission.

Many seeds still share a cell for a complete periodic sequence.

We want a compact bijective index over the distinct output sequences of a given recipe and length.

### Index construction

For m>0 use the first min(m,max(1,P/2)) representative indices.

For each representative compute its rank-zero inverse seed interval start.

The negative of this start is the base hue shift for its translated boundary set.

Store only these u32 bases.

Do not allocate all 3,133,440 boundaries in production.

Each base describes 1,530 boundaries analytically.

The maximum logical base storage is 2,048*4=8,192 bytes.

For fixed-v1 m>=8, the base vector uses 8*4=32 logical bytes.

The benchmark reported 96 inline bytes for the index struct on the tested architecture, separate from base vector heap storage.

Do not interpret these logical numbers as precise allocator or cross-platform memory measurements.

### Counting boundaries

For x in [0,Q], the unshifted number of boundaries strictly below x is:

```text
C(x)=0 if x=0
C(x)=1+floor(K*(x-1)/Q) otherwise
```

This follows from `ceil(kQ/K)<x` iff `kQ/K<=x-1`.

For a translated boundary set, count the boundaries in the circular interval from base through base+seed inclusive.

Split the interval at Q if necessary.

Sum the translated counts for all representative bases.

The result counts boundaries at or below the raw seed in sorted seed order.

### Rank and unrank

If m=0 there is exactly one sequence, selector zero and canonical seed zero.

Otherwise if cumulative count is positive, rank=count-1.

If count is zero, the seed is in the wrapped final cell, rank=B-1.

Unrank r by binary search for the smallest seed whose cumulative count exceeds r.

There are at most 32 decisions across the raw u32 domain.

That boundary is the canonical representative of the cell.

A canonical seed need not be the numerically smallest member of a wrapping interval: the choice is the cell's starting boundary, consistently ordered by boundaries.

Recovering a selector from target pairs uses joint seed inversion, then ranks a witness seed.

Out-of-range selectors and unreachable sequences are not accepted.

The exact sequence length participates in the model; count multiplication must fit the supported clock domain.

### Independent boundary-oracle controls

| Recipe/length | Boundaries | First | Last | Seed42 rank | Seed42 canonical |
|---|---:|---:|---:|---:|---:|
| Fixed m=1 | 1,530 | 1,052,689 | 4,293,212,816 | 1,529 | 4,293,212,816 |
| Fixed m=8 | 12,240 | 0 | 4,294,616,400 | 0 | 0 |
| Shifted m=2048 | 3,133,440 | 0 | 4,294,965,926 | 0 | 0 |

An earlier independent integer JavaScript calculation formed and sorted the complete boundary arrays; no Python was used.

The production code uses analytical counting, not this large oracle array.

### Interface record

Path `math/sequence.rs`.

`SequenceError`: `Model(VisionError)`, `ModelMismatch`, `OutputTooLarge`.

`SequenceIndex` owns recipe, length, cycle_ticks, period, sequence_count and a vector of u32 bases.

Important methods (check live signatures):

```text
new(recipe,length)
length()
cycle_ticks()
period()
sequence_count()
boundary_class_count()
selector_bits()
boundary_count_at_or_below(seed)
rank_for_seed(seed)
seed_for_rank(selector)
canonical_seed(seed)
rank_for_pairs(pairs)
model_for_rank(selector)
decode_prefix(selector)
```

`new` returns `Result<Option<Self>,SequenceError>`; no emitting model => None.

`rank_for_pairs` returns `Result<Option<u64>,SequenceError>`; unreachable => None.

`seed_for_rank` returns `Option<u32>`; selector outside family => None.

The other model/decode methods respect these errors and optional values.

### Verification

Nine isolated tests passed.

87 vision library tests passed.

Canonicalization verified for all 13 sampled power-of-two periods.

All 12,240 fixed sequence selectors round-tripped.

The shifted oracle enumerated 3,133,440 distinct boundaries, with 266 selector checks.

Do not say that every shifted selector was independently fully decoded; the exact boundary set and sampled rank/unrank checks plus proof are the evidence.

The largest index build remains bounded to 2,048 stored bases.

## 13. M5d: standalone descriptors and byte ledger

### Purpose

Move from in-memory proofs to actual file encode/decode and exact accounting.

Ensure decoding works without the original input file present in the decoder's working directory.

Do not use the historical ARK formats for the new proof.

Two descriptor formats are recognized by the new CLI.

K8T1 is the timing format already described.

K8S1 stores a canonical native sequence selector.

### K8S1 binary layout

```text
0..4    ASCII K8S1
4       recipe ID: 0 fixed, 1 shifted
5..13   number of RGB pairs, u64 little endian
13..    canonical selector, little endian, ceil(selector_bits/8) bytes
```

The source is interpreted as ordered six-byte RGB pairs; an invalid input length is rejected.

The exact allowed selector width is derived from recipe period and count.

Unused high bits of the selector payload are zero.

The selector must be in range.

Count and clock multiplication are checked.

The count is part of the descriptor, so very long periodic sources cannot be reconstructed from selector alone without a length.

Header size is 13 bytes.

Empty sequences need no selector payload, thus 13 bytes.

Fixed m>=8 uses 14 selection bits plus 2 padding bits, total 15 bytes.

Shifted m>=2048 uses 22 selection bits plus 2 padding bits, total 16 bytes.

At one pair, 11 selector bits require two bytes, thus 15 bytes for either recipe.

The header overhead is not optimized yet; this was a clarity and verification milestone.

No checksum, explicit seed, residual or target corpus is embedded in these descriptors.

The shared recipe law, field, mapping and decoder must be available to both sides.

They are not universal standalone executable programs.

### Exact byte ledger

The ledger separates:

- format identifier bits
- recipe identifier bits
- count bits
- selection bits
- padding bits
- recipe parameter bits (zero for these named built-ins)
- explicit seed bits (zero)
- start position bits (zero)
- mapping parameter bits (zero)
- schedule mode parameter bits (zero)
- block table bits (zero)
- residual bits (zero)
- checksum bits (zero)

A zero in a category means that category is fixed by the versioned shared model or absent, not that the associated information is magically unnecessary.

For fixed 16 pairs: 32+8+64+14+2=120 bits.

For shifted 4,096 pairs: 32+8+64+22+2=128 bits.

For timing seven bytes: 32+64+84+4=184 bits.

For timing 4,096 bytes: 32+64+49152=49248 bits.

`accounted_bits` must equal `actual_bits` and `unaccounted_bits` must be zero.

Output bytes and output bits are reported separately from stored descriptor bits.

`shared_model_required=true` is explicitly printed.

### CLI contract

Binary: `vision_repr`.

```bash
cargo build -p k8dnz-cli --bin vision_repr
cargo build --release -p k8dnz-cli --bin vision_repr
target/release/vision_repr encode-timing INPUT OUTPUT
target/release/vision_repr encode-sequence fixed INPUT OUTPUT
target/release/vision_repr encode-sequence shifted INPUT OUTPUT
target/release/vision_repr decode DESCRIPTOR OUTPUT MAX_OUTPUT_BYTES
target/release/vision_repr inspect DESCRIPTOR
```

Use actual filenames and an explicit numeric output limit when invoking.

The CLI uses create-new output semantics so an existing output file is not overwritten.

It reads the whole input/descriptor into memory; streaming is a possible future improvement, not implemented here.

A failed write can leave a partial output file; atomic temporary-file rename is not established.

Decoder checks maximum reconstructed bytes before allocation.

Malformed descriptors, lengths, padding, selectors, non-byte addresses and excessive output sizes are rejected.

The inspect path validates framing and ledger; it does not establish that every timing address maps to a byte. Semantic validation happens in decode.

### Interface record

Path `math/descriptor.rs`.

`RecipeId { FixedV1, ShiftedV1 }`, methods `to_byte`, `from_byte`, `recipe`.

`DescriptorMode { Timing, Sequence(RecipeId) }`.

`DescriptorError` variants supplied:

```text
Representation(RepresentationError)
Sequence(SequenceError)
InvalidHeader
InvalidRecipe
InvalidLength
InvalidPadding
InvalidSelector
UnreachableSequence
LengthOverflow
OutputLimitExceeded
AllocationFailed
ModelMismatch
```

`BitLedger` fields include mode, item_count, output_bytes, format_bits, recipe_id_bits, count_bits, selection_bits, padding_bits.

Methods include total_bits, total_bytes, output_bits.

```text
inspect_descriptor(bytes: &[u8]) -> Result<BitLedger, DescriptorError>
encode_timing(input: &[u8]) -> Result<Vec<u8>, DescriptorError>
encode_sequence(recipe: RecipeId, input: &[u8]) -> Result<Vec<u8>, DescriptorError>
decode_descriptor(bytes: &[u8], max_output_bytes: u64) -> Result<Vec<u8>, DescriptorError>
```

### Actual standalone proof

Proof directory: `/tmp/k8dnz-m5d.yP8MrD`.

The encoder and decoder ran in separate temporary directories and with a clean explicit environment.

The input source remained in the encoder directory; the decoder was supplied its binary, descriptor and output limit.

The equality/hash comparison was done outside the decoder.

This is practical standalone evidence, not OS-enforced sandbox isolation or a proof that no filesystem read was possible at all.

Fixed RGB input 96 bytes => K8S1 15 bytes => 96 bytes, exact.

Seven-byte binary `K8DNZ\0\xff` => K8T1 23 bytes => 7 bytes, exact.

Debug and release encoder outputs matched.

The expected too-small-output-limit failure was printed as `vision_repr: OutputLimitExceeded`.

No false success was reported for that deliberately failing command.

Fixed descriptor hex:

```text
4b 38 53 31 00 10 00 00 00 00 00 00 00 00 00
```

Binary timing descriptor hex:

```text
4b 38 54 31 07 00 00 00 00 00 00 00 20 a2 47 27 40 08 03 50 65 44 30
```

RGB source and reconstruction SHA-256:

```text
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
```

Seven-byte source and reconstruction SHA-256:

```text
07d33db9f36409c99e3e4c048b39cedccd016fa3bdaaf952b030635a89649967
```

### Verification totals

Eight isolated descriptor tests passed.

95 targeted vision library tests passed.

Eight vision cycle integration tests passed.

Two vision binary unit tests passed.

Nine vision CLI integration tests passed.

Three selected legacy cadence/golden tests passed.

117 targeted test executions in the combined suite; 125 including the repeated isolated eight.

Debug and release builds succeeded.

The native descriptors encode reachable native sequences only; invalid complementary relationships and incompatible sequences are rejected.

---

# Part IV — M6 evidence and published checkpoint

## 14. Benchmark methodology and release verification

M6a added `crates/k8dnz-core/tests/vision_bench.rs`.

The benchmark is intentionally ignored in default test runs.

Use `cargo test --release -p k8dnz-core --test vision_bench -- --ignored --nocapture --test-threads=1` for explicit measurement.

The test requires release mode.

It uses a warm-up plus five repetitions, with median timing and min/max reporting.

`Instant` is for measurement only, not simulation.

`black_box` discourages optimization away of the workload.

Assertions check exact equality of output; no timing threshold is an acceptance assertion.

Benchmark seed: decimal 305419896 = hex 0x12345678.

Fixed and shifted recipes are both exercised.

Generation uses 10,000 emissions in each case.

Distant query workload uses 4,096 indices beginning at one billion with stride 1,000,003.

Individual inverse comparison uses 128 target pairs and uncached scans over one period.

Joint inverse comparison uses 4,100 grid seeds and 8 or 16 constraints.

Canonical rank/unrank compares exact selector roundtrips.

Descriptor tests compare byte equality and exact bit ledgers.

Benchmark system recorded:

```text
rustc 1.96.1 (31fca3adb 2026-06-26)
cargo 1.96.1 (356927216 2026-06-26)
Darwin x86_64
Intel(R) Core(TM) i5-8257U CPU @ 1.40GHz
8589934592 bytes RAM
```

These are reported system/toolchain values, not assumed current in every next session.

### Release regression before benchmark

95 vision library tests passed in release.

8 core vision integration tests passed.

2 vision binary unit tests passed.

9 CLI integration tests passed.

114 targeted release test executions, zero failures.

### Generation performance

| Recipe | Emissions | Ticks stepped | State machine median ns | Direct median ns | Speedup |
|---|---:|---:|---:|---:|---:|
| Fixed | 10000 | 2560000 | 41255897 | 581701 | 70.922x |
| Shifted | 10000 | 2550000 | 41187333 | 583334 | 70.606x |

Distant fixed direct queries: 249,784 ns for 4,096 (~60 ns/op as printed).

Distant shifted direct queries: 246,310 ns for 4,096 (~60 ns/op).

No iterative scan to a billionth emission is needed.

The benchmark establishes speed relative to the specific reference iterative engine, not the fastest possible implementation of other generators.

### Individual inverse performance

| Recipe | Queries | Scan candidates | Scan median ns | Modular median ns | Speedup |
|---|---:|---:|---:|---:|---:|
| Fixed | 128 | 2048 | 117620 | 12350 | 9.523x |
| Shifted | 128 | 524288 | 28891418 | 28627 | 1009.236x |

Fixed: one reachable target, one matching index across the workload.

Shifted: 128 reachable targets, 342 matching indices.

Baseline preconstructs a model; modular inverse includes its own model construction.

The scan is uncached. A precomputed rank->index table could be faster for repeated fixed-period queries; it was not the compared algorithm.

### Joint inverse performance

| Recipe | Grid seeds | Constraints | Scan median ns | Intersection+grid median ns | Speedup |
|---|---:|---:|---:|---:|---:|
| Fixed | 4100 | 8 | 383069 | 18006 | 21.274x |
| Shifted | 4100 | 16 | 388786 | 26622 | 14.603x |

Both grids had three matching sampled seeds.

The exact domain counts are 350,896 fixed and 475,628 shifted.

Both exact solutions had one span.

The full domain counts come from the mathematical interval solver; do not claim a full-domain brute-force scan was performed.

The baseline constructs a model per grid seed and may exit early on mismatch; the mathematical path constructs one report then checks grid membership.

### Canonical indexing performance

| Recipe | Prefix | Selectors | Bits | Build median ns | Queries | Unrank median ns total | Rank median ns total |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fixed | 8 | 12240 | 14 | 1354 | 4096 | 2841298 | 276789 |
| Shifted | 2048 | 3133440 | 22 | 277470 | 256 | 52834979 | 1618001 |

Fixed unrank ~693 ns/op, rank ~67 ns/op.

Shifted unrank ~206,386 ns/op, rank ~6,320 ns/op.

Shifted unrank total min 37,193,460 ns and max 99,109,149 ns; note timing variability.

The shift in rank/unrank cost is explained by the larger number of representative boundary bases.

Fixed logical base storage 32 bytes; shifted 8,192 bytes.

Inline struct size on measured host 96 bytes in both cases.

### Descriptor performance and exact size

| Mode | Input bytes | Artifact bytes | Encode median ns | Decode median ns | Ledger bits |
|---|---:|---:|---:|---:|---:|
| Native fixed | 24576 | 15 | 1635920 | 227181 | 120 |
| Native shifted | 24576 | 16 | 1789431 | 604233 | 128 |
| Timing binary | 4096 | 6156 | 60840 | 312290 | 49248 |

All reconstructed exactly.

Fixed/shifted sources each contain 4,096 six-byte pairs.

Timing source is a deterministic xorshift-generated 4,096-byte test fixture, not a natural-text compression result.

No original text or binary file is used by the mathematical generator during decode.

### Resource measurement

Benchmark test itself completed in 1.08 s.

`/usr/bin/time -l` reported 1.50 s real.

Maximum resident set size 2,244,608 bytes (~2.14 MiB).

Peak memory footprint 1,622,016 bytes (~1.55 MiB).

These are process measurements, not isolated per-index allocation measurements.

The benchmark summary was printed again at the end of the command; it is not a second independent benchmark execution.

Full actual benchmark record is appended in Part X.

## 15. M6a.1: doctest issue and corrected baseline

The initial full workspace run after M6a executed all 352 ordinary passing tests and one intentionally ignored benchmark, but failed one Rust doctest.

The failure was in a documentation formula in `math/capacity.rs`:

```text
///     (boundary - base) mod Q
```

The indented doc text was interpreted as Rust code.

The minimal repair changed it to inline code:

```text
/// `(boundary - base) mod Q`
```

This was a documentation-only correction, not an algorithm change.

The follow-up doctest command had zero discovered doctests and zero failures.

The full corrected workspace run then ended:

```text
TOTAL passed=352 failed=0 ignored=1
Evidence directory: /tmp/k8dnz-m6-final.FpTE4I
```

The old log's doctest failure must not be ignored or treated as the final state.

The corrected M6a.1 run supersedes it.

## 16. M6b: consolidation and published state

`docs/vision-math-v1.md` was supplied as the consolidated mathematical specification and evidence summary.

It documents the reference model, math, descriptor formats, benchmark results and limitations.

The user preserved the M6 evidence under `docs/vision-evidence-v1/`.

The copies succeeded and the following SHA-256 hashes were printed by the user's Mac:

```text
dbf96c8fd4514c74e3b6780509238606f98e05a12da37b76ad5fddd92afa92c2  docs/vision-math-v1.md
a2843c6d29a85714624b28ef83982fcbd3fd7cbc81b54a9ea5ba971008594a3e  docs/vision-evidence-v1/benchmark.txt
3f18f0eb9488b24847d0fb31e26e34b7e13659fb907a09eaabbc206a14098479  docs/vision-evidence-v1/environment.txt
9fc8842404763a582a0d716c7289ef3981ad54105d11f143979010298150b5c4  docs/vision-evidence-v1/workspace-tests.txt
```

Evidence filenames and sizes as displayed: benchmark 5.9K, environment 138B, workspace 113K.

The original evidence directories were:

```text
/tmp/k8dnz-m6.5pKWy6/environment.txt
/tmp/k8dnz-m6-final.FpTE4I/workspace-tests.txt
/tmp/k8dnz-m6-bench.VHFdwt/benchmark.txt
```

Those copies are already reported successful; do not redo them unless needed.

The user chose to commit and push to main manually.

Reported commit: `c984b5a`.

Parent transition shown by push: `ab870f8..c984b5a main -> main`.

Repository: `github.com:Y3LLOWVESTS/K8DNZ.git`.

Commit summary: 26 files changed, 11,231 insertions, 1 deletion.

The line count includes documentation and evidence logs, not just Rust source.

The user used the following commit description:

> Reconstructed and mathematically verified the original Cadence mechanism, implementing fixed-frustum dynamics, deterministic color emissions, closed-form evaluation, modular inversion, exact sequence capacity analysis, and standalone reversible encoding, with 352 workspace tests passing.

This is an important reproducible checkpoint, not proof that the original experience has one unique physical mathematical explanation.

No Git commands are needed from the assistant to preserve this known checkpoint.

---

# Part V — M7a completed: field characterization

## 17. Why we started M7

M1–M6 made the existing mechanism invertible and mathematically tractable.

The current restriction is the provisional traveling spectrum's use of one effective hue coordinate.

The original account specifies orderly changing colors on one surface, not a mandatory complementary hue law.

We can investigate alternate field laws while preserving mechanics.

M7a deliberately changed no production code.

The purpose was to fully understand the existing field at every height, before attempting an extension.

## 18. M7a mathematical results

At a fixed height, let D and b be the height displacement and brightness.

Let `F(p,j,N,t,s)=RGB_b((p+D+Wt+s) mod Q)`.

The following exact identities hold at any valid height:

```text
F(p,j,N,t,s)=F(p,j,N,0,s+Wt)
F(p,j,N,t,s)=F(0,j,N,t,s+p)
F(p,j,N,t,s)=F(p+d,j,N,t,s-d)
```

All phase and seed sums in these expressions are modulo Q.

They hold for both samples of an antipodal pair as well.

The field's angular position, time and seed contributions are interchangeable as hue offsets at a fixed height.

Do not infer that compensating a seed also changes the actual mechanical alignment or preserves a different trajectory.

### Full alphabet at one brightness

At b in [128,255], define K_b=6b.

For hue h, rank k=floor(K_b*h/Q).

The sector equals floor(k/b).

The up step equals k mod b, and down=b-up.

This follows from taking the sector and fractional piece of 6h/Q before multiplying the fraction by b; b is an integer.

Every rank has a nonempty half-open raw interval `[ceil(kQ/K_b),ceil((k+1)Q/K_b))`.

The intervals partition Q exactly.

Widths are floor(Q/K_b) or ceil(Q/K_b).

The rank colors are distinct: one channel is zero, another is b, and the remaining one follows the sector ramp; the boundary convention avoids duplicate corner values.

The antipodal sample equals b minus each channel of the first.

Therefore the number of distinct ordered antipodal pairs at brightness b is exactly 6b.

### Combined surface alphabet

Brightness is recovered as the maximum of the three channels of either RGB sample.

Thus distinct brightness levels have disjoint color alphabets.

The minimum brightness is 128 and maximum 255, all 128 values reachable.

```text
sum_{b=128}^{255} 6b
=6*128*(128+255)/2
=147072
```

This is ~17.17 bits of selection capacity across the union of surface pairs.

It is not the authorized upper-rim emission alphabet.

At the top, only b=255 is sampled for emission; its alphabet stays exactly 1,530.

No path sampling or additional emission mode was introduced.

### Reference climb multiplicities

For N=128:

B(0,128)=128.

For 1<=j<=128, floor(127j/128)=j-1 except at j=128 where it equals 127, still j-1.

Hence B(j,128)=127+j for positive j.

There are 129 discrete climb states.

b=128 occurs at j=0 and j=1.

b=129..255 each occurs once.

At bottom and step one the hue displacement differs, but a compensating seed gives the same RGB pair.

At step two brightness differs, so its pair cannot match one at b=128.

The height ambiguity is an exact model property, not an error.

M7a uses N=127 as a diagnostic to enumerate each brightness exactly once with j=b-128.

This does not change the fixed reference N=128.

### Temporal coverage at each brightness

W=5Q/4096; 5 is coprime to 4096.

As t traverses 0..4095, temporal hue offsets permute every point of a uniform lattice of spacing g=Q/4096=1,048,576.

Adding a fixed position, seed and height shift translates that lattice.

For K_b<=1530<4096, each rank interval is wider than the lattice spacing.

Therefore all 6b ranks appear for any fixed position, height and seed over one field period.

The exact count in each rank is floor(4096/K_b) or ceil(4096/K_b).

To justify the floor/ceil bound with integer quantization, lattice points are integer raw hues. Membership in the rounded integer interval is equivalent to membership in the underlying half-open rational interval `[kQ/K_b,(k+1)Q/K_b)`. Its length in lattice spacings is exactly 4096/K_b.

A uniform periodic lattice has either floor or ceil of that length in any such interval.

If r=4096 mod K_b>0, exactly r ranks attain the higher count because the sum of all counts is 4096.

| Brightness | Ranks | Min hits | Max hits | Higher count ranks |
|---:|---:|---:|---:|---:|
| 128 | 768 | 5 | 6 | 256 |
| 191 | 1146 | 3 | 4 | 658 |
| 255 | 1530 | 2 | 3 | 1036 |

These multiplicities concern unrestricted temporal sampling, not the mechanics that authorize emissions only every T ticks.

### Symmetries and exact fundamental period

At fixed height:

F(p+H)=b*ones-F(p).

Adding H to phase swaps an ordered pair.

Adding H to seed swaps an ordered pair.

Adding 2048 to the tick shifts hue by 5H=H mod Q and swaps an ordered pair.

Adding 4096 to tick repeats the field exactly.

A pair cannot equal its swapped version under this field: one color has at least a zero and a b channel, b>0, so it cannot equal its complement.

The fundamental period of a periodic sequence divides any full period, here 4096.

Every proper divisor of 4096 divides 2048.

The half-period swap rules out every such divisor.

Thus 4096 is the exact fundamental temporal period for fixed position and height.

A sampled mechanical period is a separate quantity and may be smaller.

### Symmetric and antisymmetric decomposition

Use doubled components to avoid fractions:

```text
E2(p)=F(p)+F(p+H)
O2(p)=F(p)-F(p+H)
E2(p+H)=E2(p)
O2(p+H)=-O2(p)
F(p)=(E2(p)+O2(p))/2
F(p+H)=(E2(p)-O2(p))/2
```

For fixed-v1, E2=(b,b,b), independent of p,t,s at a fixed height.

All angular and temporal variation at that height is in O2.

This is the precise mathematical limitation that motivates M7b.

It does not follow that every nonconstant E2 automatically increases alphabet capacity or improves compression.

A field could have nonconstant E2 yet depend on the same one-dimensional phase.

We need to analyze independent degrees of freedom and actual reachable quantized pairs, not simply count wave terms.

## 19. M7a test file and acceptance results

New files:

```text
crates/k8dnz-core/tests/vision_field_characterization.rs
docs/vision-field-m7a.md
```

The six integration tests use the actual public `k8dnz_core::vision::color_at` implementation and an independent canonical-rank formula.

No production source modifications were intended or required.

### Test 1: `vision_field_exact_surface_alphabet`

For b=128..255 choose j=b-128, N=127.

For each canonical rank form exact low and high boundaries.

Compute actual phase by compensating the height shift.

Sample first raw hue, last raw hue, and preceding raw hue (wrapping around zero).

Compare both antipodal samples against independent rank construction.

Check widths are floor or ceil of Q/K_b.

Sum the widths and require Q.

Require unique pair within slice and across brightness slices.

Check maximum channel equals b, minimum channel equals zero.

Check all three sums equal b and a swap changes the pair.

Observed: 147,072 boundaries, 147,072 distinct pairs, 441,216 probes.

These are all quantization cells and selected boundary-adjacent probes, not exhaustive enumeration of every raw hue at every brightness.

### Test 2: `vision_field_reference_climb_brightness`

N=128, sample all 129 j states.

Compare max channel against 128+floor(127j/N).

Require 128 distinct brightnesses, b=128 occurring twice and all others once.

Require sum of distinct brightness alphabets equals 147,072.

Observed: all assertions passed.

### Test 3: `vision_field_phase_time_seed_equivalence`

Use seed 0x12345678.

Traverse all 4,096 tick residues with varied phases.

Use j in [0,1,32,64,127,128].

Compare time-as-seed, phase-as-seed and compensated phase/seed pairs.

Verify every time offset distinct.

Also exercise tick values up to u64::MAX safely via modulo reduction.

Observed: 73,728 tested equivalences plus additional maximum-tick checks.

### Test 4: `vision_field_exact_temporal_coverage`

Use fixed diagnostic phase 0x89ABCDEF and seed 0x13579BDF.

Enumerate all 4,096 ticks for each of 128 brightness values.

Count unique ordered pairs and hit multiplicities.

Check lower/middle/upper reported examples.

Observed: 524,288 samples, complete coverage at all brightness levels.

This verifies one set of translated lattice coordinates exhaustively across ticks and brightness; the universal statement for all translated phases follows from the lattice proof.

### Test 5: `vision_field_antipodal_temporal_symmetry`

All 128 brightness levels.

Five phases including zero, one, 0x12345678, H, u32::MAX.

Six tick cases including wrap and near-maximum checked time.

Verify phase half-turn, seed half-turn and time half-period swaps.

Verify full-period recurrence.

Verify doubled component identities using signed i16.

Observed: 3,840 states, all passed.

### Test 6: `vision_field_height_alias`

N=128, j=0 vs j=1, same brightness b=128.

Test every one of 768 ranks with seed compensation for D shift.

Compare j=2 with compensated hue but distinct brightness; must differ.

Observed: 768 equivalent pairs and distinct next-brightness samples, all passed.

## 20. M7a installation mishap and repair

The first isolated compile failed because the complete Bash creation block was pasted into the `.rs` file.

Exact errors included:

```text
error: character literal may only contain one codepoint
 --> crates/k8dnz-core/tests/vision_field_characterization.rs:5:66
5 | cat > crates/k8dnz-core/tests/vision_field_characterization.rs <<'EOF'
error: expected one of `!` or `::`, found `/`
 --> crates/k8dnz-core/tests/vision_field_characterization.rs:1:4
1 | cd /Users/mymac/Desktop/K8DNZ
```

This was not a mathematical failure.

A repair command backed up the malformed file, extracted from the first Rust `use std::collections::{BTreeMap, BTreeSet};` through the first exact closing `EOF`, verified six test annotations, copied the extracted Rust and ran rustfmt on that file only.

Backup directory: `/tmp/k8dnz-m7a-repair.wh0LeQ`.

The documentation file was inspected with head/tail and appeared correctly formatted, without the shell wrapper.

The user also ran `cargo clean`, so the subsequent successful test compiled dependencies and core fresh.

Do not repeat the repair on the already repaired file; the extraction deliberately assumes a wrapper is present.

Do not clean again merely because a new patch starts.

### Actual isolated result

```text
M7A_SYMMETRY states=3840 half_period_swaps=true full_period_repeats=true constant_even_component=true
M7A_SURFACE brightness_levels=128 distinct_pairs=147072 boundaries=147072 boundary_probes=441216
M7A_TEMPORAL_SLICE brightness=128 alphabet=768 min_hits=5 max_hits=6
M7A_TEMPORAL_SLICE brightness=191 alphabet=1146 min_hits=3 max_hits=4
M7A_TEMPORAL_SLICE brightness=255 alphabet=1530 min_hits=2 max_hits=3
M7A_TEMPORAL_COVERAGE brightness_levels=128 samples=524288 complete_coverage=true
M7A_HEIGHT_ALIAS equivalent_slices=0,1 equivalent_pairs=768 different_brightness_separable=true
M7A_EQUIVALENCE identities=73728 distinct_time_offsets=4096 maximum_tick_verified=true
M7A_REFERENCE_CLIMB states=129 brightness_levels=128 repeated_brightness=128 surface_alphabet=147072
test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.24s
Evidence directory: /tmp/k8dnz-m7a.XRtOuy
```

This excerpt preserves the substantive output lines; the terminal also included test-name prefixes, `ok` lines and duplicated grep summary.

### Full workspace result

The complete workspace was rebuilt after the clean and ran all targets.

The core library target had 96 tests, of which 95 are the new vision tests and one is preexisting.

The new integration suite had six tests and passed in 0.62s in the full run.

The CLI vision tests and both golden stream tests remained green.

The release benchmark remained intentionally ignored.

All doc-test targets passed.

Final summary:

```text
TOTAL passed=358 failed=0 ignored=1
Evidence directory: /tmp/k8dnz-m7a-workspace.ix9D4e
```

Source: `Pasted text(20261213-184043).txt`, final summary lines 2611–2620 (conversation display numbering).

The user asked whether to conclude the session; we agreed because M7a now has a fully passing acceptance gate, and M7b is a distinct research phase.

### Warning triage

Known legacy warnings still occur:

- unused `same_free`, `same_lock`, `same_quant` imports in `recipe/format.rs`.
- unused `gen_pred_stream_with_omega` in `lane/mod.rs`.
- unused variables in old ApexTrace tests/CLI.
- legacy dead fields/functions in law-program code.

They are warnings, not test failures in this log.

Do not run broad automatic `cargo fix` during M7b to remove them.

The old code is outside the present research scope.

---

# Part VI — What the project has proved, and what it has not

## 21. Accurate scientific claims

Verified: a deterministic fixed-geometry state machine obeys the specified integer reference trajectory and produces the expected bytes.

Verified: direct modular contact and closed-form motion match the sequential engine across tested cases.

Verified: inverse emission indices, individual seed intervals and joint constraints match test oracles.

Deduction plus verification: the exact fixed-v1 family counts follow from the rank-boundary mathematics.

Verified: canonical indexing can select reachable native sequences without serializing a redundant raw seed.

Verified: native sequence descriptors decode exactly in practical standalone tests.

Verified: every arbitrary byte and every two-byte message can be represented losslessly by the K8T1 timing mapping.

Verified negative: the specified consecutive shared-seed byte mapping cannot represent any two-byte message under fixed or shifted recipe.

Verified negative: K8T1 expands arbitrary input; it does not compress it.

Verified: the current field's union of brightness-dependent antipodal alphabets has 147,072 pairs.

Deduction plus verification: temporal lattice coverage and exact complement symmetry explain the current field's limitations.

Not verified: that any of these mathematical tools are novel relative to the literature.

Not verified: superior practical compression on an independent corpus using the new mechanism.

Not verified: that the original vision specifies these exact numbers or field law uniquely.

Not verified: cross-architecture reproducibility beyond current local debug/release evidence.

Not verified: a visually reviewed renderer of the actual trace.

Not verified: an acoustic interpretation of the hum.

## 22. Honest compression results

### Native fixed-v1 sequences

A 24,576-byte stream of 4,096 native RGB pairs was represented in a 15-byte K8S1 file and decoded exactly.

Reduction = 1-15/24576 = 99.93896484375%.

Ratio = 24576/15 = 1638.4:1.

The source is a highly periodic member of the decoder's built-in family.

### Native shifted-v1 sequences

A 24,576-byte stream of 4,096 native RGB pairs was represented in 16 bytes and decoded exactly.

Reduction = 99.9348958333%.

Ratio = 1536:1.

The source belongs to the shifted native family, not arbitrary text.

### Arbitrary binary timing representation

4,096 bytes => 6,156 bytes => exact reconstructed 4,096 bytes.

Expansion = (6156-4096)/4096 = 50.29296875%.

This shows representation/reversibility, not compression.

### Why the distinction matters

A mathematical program that regenerates a known structured sequence is a legitimate compression description of that sequence.

A large compression ratio on a generator's own output is expected when the source has a short algorithmic description.

It does not establish that independently supplied data belongs to the same family or can be economically mapped into it.

The decoder's built-in shared law is part of the experiment's assumptions.

A target-specific law hidden in the decoder is not a valid general-purpose comparison.

## 23. Historical compression research remains separate

The older README states a best 701-byte program-only/pure-body artifact for 4,201-byte Genesis1, approximately 83.3% reduction, with zero selected overrides and bridge segments.

The December 11 build plan also records a different 1,529-byte standalone ARK1 result with 1,407 override bytes.

The old compact replay path may contain compressed materialized target content.

Do not combine these historical numbers with fixed-v1 measurements or claim they validate its field or mechanics.

The original target was a 247,737-byte Genesis text reconstructed from an artifact <=2,048 bytes, with a general decoder and no corpus embedded.

That target requires approximately 99.173% reduction or 120.97:1 ratio.

It remains an ambitious research objective, not an achieved result or guaranteed feasible milestone.

The older suggested 92–95% goals for Genesis1, later Genesis2–5 generalization and cascading compression are historical priorities, not immediate M7 tasks.

Preserve their evidence and code; leave optimization suspended until the new mechanism's field research is understood.

## 24. Information theory and model accounting

A fixed recipe with an s-bit seed produces at most 2^s distinct outputs of any specified length.

A 32-bit seed cannot specify more than 2^32 distinct outputs of any fixed length, regardless of the number of generated ticks, apparent complexity or output bytes.

Quantization often reduces this number further, as the exact M5a counts show.

Two RGB colors can contain at most 48 raw bits as a data object, but the current generator can reach only 1,530 upper pairs (~10.58 bits of selection capacity).

If two six-sector colors were independently selectable at top, the pair alphabet could reach 1530^2=2,340,900 possibilities (~21.16 bits).

Two unrestricted RGB colors would have 2^48=281,474,976,710,656 possible ordered pairs.

These are theoretical alphabets of different constraints, not proofs of reachable sequences, and the unrestricted RGB alphabet is not reachable solely by choosing a 32-bit seed at a fixed tick.

Additional field complexity consumes seed, law or selection information if it is variable between artifacts.

Time is an input coordinate, not a source of free encoded information.

A decoder that searches for matching output requires enough information to know which candidate is the intended output.

The existence of an occurrence in a long stream does not eliminate the cost of its address.

### General counting limit

There are 2^n binary strings of length n.

There are only 2^n-1 strings of all shorter lengths combined.

No lossless injective encoding can shorten every n-bit input.

For fixed decoder/model and a maximum descriptor size D bytes, the number of descriptors of length at most D is finite, at most the sum of 256^k for k=0..D.

Long outputs may have short descriptions, but most arbitrary strings do not.

A mathematical generator cannot evade this counting limit.

### Actual cost equation

```text
C_total = C_format + C_recipe + C_seed + C_count
        + C_selection + C_mapping + C_schedule
        + C_corrections + C_padding + C_integrity
        + other decoder-essential metadata
```

Measure final file bytes, not just payload bits.

For a fixed shared format, its common decoder code is not charged per object in ordinary codec comparison; any target-specific model or data must be counted and disclosed.

The full deployed decoder/model size can be recorded as a separate metric.

A new compression claim requires byte-perfect reconstruction and C_total below original file size on independently specified data.

A competitive claim further requires comparison with meaningful baselines using equivalent lossless conditions.

## 25. Engineering assessment at this checkpoint

Earlier session assessment was qualitative: mathematical foundation 9/10, research prototype 7/10, practical codec progress 4/10, original extreme-compression objective 2/10.

Those are subjective engineering ratings, not measured probabilities or percentages of project completion.

The session itself was assessed 9/10 because we completed a substantial verified mathematical milestone with a stable workspace.

The useful achievement is exact understanding and falsifiability, not the isolated high native compression ratio.

We should continue the research with defined stopping conditions and evidence that added complexity improves useful capacity or description cost.

Do not assume progress is linear or a breakthrough is inevitable.

---
# Part VII — M7b research plan (proposed, not implemented)

## 26. Research question and explicit boundaries

M7b is a mathematical design milestone.

Do not replace fixed-v1, do not introduce a new production field format, and do not resume fitting compression targets during this milestone.

The central question is how a single evolving field can allow two antipodal dots to obtain more expressive color relationships while retaining a mathematically tractable inverse.

The original description supports changing orderly colors. It does not specify a spectrum-only law, exact amplitudes, a specific harmonic count, an RGB color space, a particular seed structure, or independent color generators for each dot.

The candidate laws below are engineering hypotheses, not recovered details of the user's vision.

A future field should preserve one shared function of spatial location, height, absolute tick and explicit model parameters.

The existing reference stays reproducible and separately named.

A successful candidate must be analyzable rather than merely visually complex or random-looking.

A mathematically richer field can still be unsuitable for compression if it has an expensive inverse, overly large parameter description, or poor relationships to independent data.

### Distinct questions to keep separate

1. Does the new field violate the old complement relation?
2. Does it support more quantized pairs at a fixed height and tick across all allowed seeds?
3. Does one fixed seed visit more pairs across actual emission times?
4. Does it support a larger family of ordered sequences across seeds?
5. Can a desired pair or sequence be inverted efficiently?
6. Can its outputs be indexed canonically, without storing redundant seed information?
7. Does it improve the total description cost on independently supplied data?

These are not equivalent objectives.

An affirmative answer to question one is not sufficient evidence for question two.

An affirmative answer to question two does not prove that one seed covers the full alphabet.

An affirmative answer to question three does not prove that target sequences are jointly reachable.

An affirmative answer to question four does not imply that the selector is smaller than the target data.

Question seven ultimately matters for codec usefulness, but it is deliberately downstream from the mathematical work.

## 27. General antipodal decomposition

For an integer scalar or vector surface function F(p), define:

```text
E2(p) = F(p)+F(p+H)
O2(p) = F(p)-F(p+H)
```

The height, tick and seed arguments are held fixed in these expressions.

Under a half-turn translation:

```text
E2(p+H)=E2(p)
O2(p+H)=-O2(p)
```

These equations follow by substituting p+H and using p+2H=p modulo Q.

The inverse equations are:

```text
F(p)=(E2+O2)/2
F(p+H)=(E2-O2)/2
```

For a channel restricted to integer values 0..b, an arbitrary proposed E2/O2 pair is valid precisely when:

```text
0 <= E2 <= 2b
abs(O2) <= min(E2,2b-E2)
E2 mod 2 = O2 mod 2
```

The parity condition ensures both divisions by two are integral.

The magnitude condition ensures both recovered values lie in range.

These conditions apply independently per channel for unrestricted RGB in the range 0..b.

A spectrum-only RGB model additionally requires both samples to lie on the six-sector boundary of its color cube.

That extra constraint is not captured by the channel bounds alone.

### Field harmonic interpretation

If a periodic spatial wave G has argument `k*p+phase` modulo Q, then a half turn of p translates its argument by kH.

For even k the argument is unchanged modulo Q.

For odd k the argument shifts by H.

If G(x+H)=-G(x), an even harmonic of G is antipodally symmetric and an odd harmonic is antisymmetric.

This is the exact integer analogue of the usual half-turn parity of Fourier harmonics.

We do not need trigonometric floating-point evaluation in the engine.

A triangular wave with exact half-turn antisymmetry is sufficient for first experiments.

Do not import the old `tri_wave.rs` unchanged into this analysis; its actual range and prior conventions differ from the candidate below.

### A critical subtlety

Adding an even modulation to the scalar hue is NOT sufficient to break the fixed-v1 complementary hue relationship.

For example:

```text
h(p)=p+u+G(2p) mod Q
h(p+H)=p+H+u+G(2p) mod Q
```

Then `h(p+H)=h(p)+H`, so the RGB complements remain exact with the same brightness law.

This is a useful negative control for M7b.

Even/odd decomposition of the RGB field is not identical to even/odd decomposition of the scalar hue coordinate.

To change the hue difference between antipodal samples, introduce a nontrivial antisymmetric hue displacement, change brightness/color law, or design a direct channel field satisfying the integer range constraints.

A nonconstant symmetric RGB component is a consequence to measure, not a guarantee that any chosen wave term will produce it.

## 28. Candidate A — two-phase shared hue law

This is a proposed mathematically simple experiment for M7b, not a selected production field.

Keep Q,H,N,D(j,N), the existing brightness law and six-sector RGB quantizer.

Define a signed spatial triangular function:

```text
p0 = integer representative of p in [0,Q)
d = min(p0,Q-p0)
tri(p) = H-2*d
```

The value range is [-H,H].

At p=0, tri=H.

At p=Q/4, tri=0.

At p=H, tri=-H.

At p=3Q/4, tri=0.

At the wrap back to zero, tri returns to H.

For every p, `tri(p+H)=-tri(p)` exactly.

The unquantized piecewise-linear interpolation is continuous around the circular coordinate.

Define common hue offset u and signed differential amplitude v.

For example:

```text
h(p,j,N,t) = (p + D(j,N) + W*t + u + trunc(v*tri(p)/H)) mod Q
```

The explicit temporal term can be reduced modulo 4096 before multiplication.

Use signed widened integer multiplication for v*tri(p).

Truncation toward zero is one candidate rounding rule; it preserves exact negation when the sign flips.

Document it explicitly, especially for negative values. Floor rounding would not have the same odd-symmetry behavior at nonintegral products.

Use `rem_euclid(Q)` or an equivalent carefully checked wrap for signed values before conversion to u32.

At p=0 and p=H the triangular product divides exactly.

At the top, let c=Q/4+W*t+u modulo Q. Then:

```text
h_A = c+v mod Q
h_C = c-v+H mod Q
```

These endpoints preserve the same shared-surface law; neither function has a dot ID argument.

The opposite location is sampled by replacing p with p+H.

When v=0 and u=s (using a full raw u32 common phase), the field reduces to the original law. A split-seed experimental family may restrict the values of u and therefore is not a drop-in replacement for arbitrary v1 seeds.

The hue difference is `H-2v mod Q` at the reference endpoints.

When v=Q/4, the hues coincide.

When v is zero or a multiple of H, they are complementary.

An equal-color pair is possible in this candidate; fixed-v1 cannot emit one.

This would prove a concrete extension of the complement relationship, not independent-file compression.

### Full-phase idealization and kernel

Temporarily allow u and v independently across Z/QZ.

At fixed height/tick, absorb the common known offset into c.

The map from (c,v) to (h_A,h_C-H) is:

```text
(c,v) -> (c+v,c-v) mod Q
```

Its determinant is -2, not a unit modulo the even modulus Q.

It is not a bijection on the full raw two-phase space.

The kernel consists of (0,0) and (H,H).

The image has Q^2/2 raw ordered phase pairs, exactly those with equal parity of the two phase representatives (after the known even H shift).

This matters for any inverse; dividing by two modulo Q without accounting for parity and the two solutions is wrong.

The RGB rank bins are much wider than one raw unit, so both parities are present in every bin.

Consequently every ordered pair of top spectrum ranks can be reached across the unrestricted two-phase domain.

This claim follows from choosing same-parity representatives and solving the two linear equations; it does not assert that all such pairs are reachable along one time trajectory.

A full pair of 32-bit phases would use 64 parameter bits, which is unnecessarily large for the one-pair target and may be costly to serialize.

M7b should first examine a smaller 32-bit total parameter family.

## 29. Candidate A with a fixed 32-bit seed budget

### Parameter lattice

Let L=2^16=65,536.

Let the seed's upper 16 bits select u_idx in [0,L).

Let the lower 16 bits select a differential phase v_idx in [0,L), interpreted as a centered signed representative when used in the spatial formula.

Set:

```text
u = u_idx * L
v = signed16(v_idx) * L
```

Use explicit sign extension or a documented mapping rather than relying on accidental narrowing behavior.

A full 32-bit seed has L^2=2^32 possibilities.

The raw phases are both constrained to the lattice of spacing L.

At the top, D=Q/4 and W*t are multiples of L, since W=5*2^20.

Thus the top landing phases can be written in units of L as:

```text
x = (a+u_idx+v_idx) mod L
y = (a+u_idx-v_idx+L/2) mod L
```

where a is the known top height/time offset in lattice units.

For the other allowed landing orientation, the ordered pair is swapped by evaluating the same field at H and 0.

The lattice map has the same two-element kernel and equal-parity image as the full-phase idealization.

No need to add more seed bits simply to make two top hue ranks selectable.

### Constructive exact rank-alphabet proof (proposed deduction)

A top rank k corresponds on this lattice to integer coordinates:

```text
J_k=[ceil(k*L/1530),ceil((k+1)*L/1530))
```

Every interval contains 42 or 43 lattice coordinates.

Every interval therefore contains both even and odd representatives.

For any target rank pair (k_A,k_C), choose x from J_A and y from J_C with equal parity.

Because L/2 is even, x+y-L/2 is even.

Because x-y+L/2 is even, both half sums are ordinary integers.

Choose one modular solution:

```text
c_idx=(x+y-L/2)/2 mod L
v_idx=(x-y+L/2)/2 mod L
u_idx=c_idx-a mod L
```

All divisions in this construction are exact integer divisions before modular reduction.

A second equivalent raw phase solution is obtained by adding L/2 to both c_idx and v_idx.

Convert the chosen u_idx and v_idx to the split seed.

Forward-sample both endpoints and recover the requested ranks.

Therefore this candidate has exactly 1530^2=2,340,900 possible ordered spectrum pairs at a fixed top sampling tick across its 32-bit seed domain, if implemented as specified.

The upper bound is simply the Cartesian product of the two spectrum alphabets; the constructive argument attains it.

This is an analytical research lead, not yet a test result or a promise that M7c will use this design.

### Why this candidate is worth studying

It provides a clean control case with a much larger pointwise alphabet and a direct constructive inverse.

It preserves a common field, not separate per-dot generators.

It needs no floating-point calculations.

It has a small bounded spatial function.

It has a concrete 32-bit parameter budget, so its capacity claims can be compared fairly to fixed-v1.

It preserves existing mechanical event times by construction if connected only at the field sampling layer.

It also exposes important limitations immediately.

### Why this candidate is not automatically sufficient

At a fixed seed, v is constant.

The two top hue phases are shifted together by the same temporal term.

The hue difference is constant at the reference landing coordinates.

Thus one seed's ordered output over time still follows a one-dimensional curve in the two-hue space.

It cannot visit all 2,340,900 rank pairs within a 4,096-sample period.

The fixed-v1 mechanical cycle still samples just 16 time phases before raw field recurrence.

The shifted diagnostic samples 4,096 temporal phases; at most 4,096 different pairs can occur, and potentially fewer.

Across a full continuous common phase with fixed differential phase, the number of rank transitions is at most the union of two translated 1,530-boundary sets, so no more than 3,060 distinct pairs occur along that curve.

Quantization collisions can reduce actual counts.

Different seeds can share the same raw endpoint phases because of the two-element kernel, and additional quantization equivalences can occur.

At fixed length the entire output family cannot exceed 2^32 (and for top samples of this exact candidate with fixed orientation, the endpoint kernel implies a stronger upper bound of 2^31).

Intermediate surface samples need not be equivalent under that endpoint kernel; the stronger bound concerns upper-rim emission sequences only.

A large pointwise alphabet is not the same as a useful family of long sequences.

This candidate may be a good M7b analytical benchmark even if a more dynamic alternative is eventually chosen.

## 30. Candidate B — time-varying differential wave

This is a separate research option, not a requirement or implemented design.

Instead of a constant v, permit a deterministic signed amplitude v(t) driven by an additional temporal wave.

For example, combine a fixed seed-dependent differential phase with a periodic triangular modulation, or modulate the antisymmetric spatial wave's amplitude by an integer periodic function of tick.

Do not choose an unbounded amplitude that makes integer range or wrap behavior ambiguous.

Do not use a sawtooth reset that causes a hidden discontinuity in the middle of the surface unless it is an intentional documented field property.

A bounded triangle with exact modular phase can avoid a large seam jump.

The common and differential contributions should have independently analyzable phase periods.

A model with two temporal periods that are both powers of two has joint state period equal to the larger period, not their product.

If choosing coprime time periods to increase recurrence, account for absolute clock multiplication, and use overflow-safe lcm arithmetic.

A long temporal period is not equivalent to a large reachable alphabet or high entropy.

For a candidate with time varying v(t), top hue difference becomes `H-2v(t)`.

This may allow one seed to explore additional relationships over time.

Measure exactly how many pairs and sequences are reached, rather than estimating from nominal frequencies.

The first proof target is tractable independent phase dimensions; the second is efficient inversion.

Avoid an arbitrary hash or PRNG of t that destroys the mathematical structure simply to make the output seem more varied.

### Candidate C — direct channel decomposition

An alternative is to specify bounded E2 and O2 vectors directly using integer symmetric/antisymmetric waves.

The range and parity conditions in section 27 are mandatory if both RGB values are to be integers in range.

Clipping can hide noninvertibility and create large collapsed regions; if used, explicitly quantify them.

This candidate need not restrict each RGB color to the six-sector spectrum.

A wider color cube has a higher theoretical alphabet but may greatly complicate exact inverse and rank/unrank.

Do not start with all 48 bits of unrestricted output as a goal; start with the simplest law whose independent capacity can be proved.

### Candidate comparison criteria

| Criterion | Fixed-v1 | Candidate A | Candidate B | Candidate C |
|---|---|---|---|---|
| Shared field | Yes | Proposed yes | Required | Required |
| Exact fixed geometry | Yes | Unchanged | Unchanged | Unchanged |
| Same motion | Yes | Unchanged | Unchanged | Unchanged |
| Complement relation | Exact | Not generally | Not generally | Depends on law |
| Pointwise top spectrum alphabet | 1530 | 2340900 by proposed proof | Unknown until law | May differ |
| Per-seed temporal diversity | Verified | Bounded common-phase curve | To establish | To establish |
| Exact inverse | Verified | Constructive endpoint witness | To establish | To establish |
| Seed budget | 32 bits | Proposed 32 bits | Choose and account | Choose and account |
| Production readiness | Reference | None | None | None |

M7b should select one narrow candidate only after comparing the exact mathematical implications.

No user approval of a specific candidate law is established yet.

## 31. Suggested M7b tests and independent oracle strategy

Keep tests isolated from production field changes in the first mathematics patch.

A possible file is `crates/k8dnz-core/tests/vision_field_wave_math.rs`; this name is proposed, not already created.

A possible document is `docs/vision-field-m7b.md`; this is also proposed.

Do not add them if the live tree already contains a differently named equivalent experiment without review.

### Test groups

- Exact integer triangular wave endpoints, wrap and half-turn negation.
- Even harmonic half-turn invariance for several small even k.
- Odd harmonic half-turn negation for several small odd k.
- Signed multiplication and truncation toward zero at nonintegral values.
- General E2/O2 range and parity constraints and reconstruction.
- Counterexample: even-only hue modulation does not break complementary colors.
- Counterexample: nonconstant symmetric RGB component alone need not introduce an independent dimension.
- Candidate A same-color pair at v=Q/4.
- Candidate A v=0 comparison with v1 for common phases on the candidate lattice.
- Full split-seed forward/inverse endpoint map on a reduced exact lattice.
- Kernel multiplicity exactly two in the reduced raw endpoint space.
- Rank-interval nonemptiness and both parities for every one of 1530 top ranks on the full 16-bit lattice.
- Constructive witnesses for all ordered rank pairs, if practical, or a proof plus independently verified boundary-heavy sample.
- Explicit orientation swap control using the other upper diameter endpoint.
- Maximum tick modulo behavior without raw-clock wrap.
- Maximum phase and amplitude boundaries, including negative amplitude.
- No new output at a mechanically unauthorized tick.
- Unchanged fixed-v1 96-byte hash and all existing regression targets.

### Proposed reduced-grid oracle

Use a small even power-of-two lattice M, e.g. 16 or 32.

Enumerate all (u,v) parameter combinations.

Enumerate all endpoint coordinate pairs (x,y).

Compute the forward mapping and count preimages.

Require zero preimages for opposite parity and exactly two for equal parity.

Independently derive inverse witnesses without calling the forward implementation's helpers.

Check those witnesses against the forward law.

Do not use a reduced lattice too small for a claimed full-rank alphabet; the rank coverage theorem requires each chosen rank interval to have both parities.

For rank tests on a reduced lattice, choose a small compatible K, and explicitly label the reduced experiment.

The reduced-grid test validates modular structure and implementation assumptions; it does not substitute for the full-scale arithmetic proof.

### Full-scale candidate-A witness test

The full ordered rank product is 2,340,900 cases, small enough to consider a release-mode diagnostic without enumerating 2^32 seeds.

For every target (rA,rC), choose the smallest even coordinate in each rank interval.

Use the constructive inverse formula to derive one seed.

Re-evaluate the two endpoint hues using the candidate field, then compute canonical ranks independently.

Assert the result equals the target.

Track failures, elapsed time and bounded memory.

Do not need to store all pairs in a BTreeSet when a constructive witness for every enumerated target establishes surjectivity and the product is an obvious upper bound.

If a full loop is too costly for ordinary debug regression, keep a representative debug test and an explicit release full-domain proof test. Document which was actually run.

No benchmark timing thresholds should become correctness assertions.

### Mathematical proof standards

Use widened integers for products and bounds.

State domain assumptions: Q, lattice, top j=N, tick residue, recipe and orientation.

Distinguish raw coordinate surjectivity from quantized rank surjectivity.

Account for kernel multiplicity; do not accidentally divide a nonunit modulo Q.

Prove or test seam behavior at zero and Q-1.

Check independently whether quantization reduces a period.

If field inversion turns into an exponential search, report it; do not claim the baseline inversion theorem still applies.

If the first candidate increases alphabet but offers no interesting sequence diversity, retain that as a useful result and decide whether Candidate B is justified.

## 32. M7b acceptance gate and M7c transition

Before M7b closes:

- Record at least one rigorous field extension with explicit domain and parameter budget.
- State all assumptions not supplied by the original vision.
- Verify general decomposition identities and validity constraints.
- Include a negative control demonstrating the insufficiency of even-only hue modulation.
- Derive the exact top-rank reachability or a rigorous bound for the selected candidate.
- Derive or bound its period and its fixed-seed pair diversity.
- Distinguish pointwise and sequence capacity.
- Provide an inverse witness or clearly identify why an efficient inverse is unavailable.
- Preserve fixed-v1 outputs and pass the full workspace regression.
- Record actual tests, not predicted counts as if observed.

Only then decide whether to implement the experimental field in M7c.

Do not automatically use candidate A merely because the notes give its mathematics.

The user can decide whether its behavior is consistent with the desired original moving color surface.

### M7c architecture options

The narrowest integration may sample an alternate field from the same validated closed-form trajectory and maintain a separate research API.

Another option is a new explicit model version with a typed field recipe and independent sampler.

Do not globally parameterize every legacy interface until the experimental law proves useful.

Do not change the semantics of `VisionRecipe::ID`, `RecipeId::FixedV1`, `RecipeId::ShiftedV1`, K8S1 or K8T1.

If a new descriptor is later warranted, assign a new version/recipe identifier only after exact inverse and sequence capacity have been established.

A separate model can share `Turn32`, `Rgb`, geometry and mechanical record structures.

It should not depend on the original input text during generation.

Existing `ClosedForm` currently uses fixed-v1 field sampling, so a future adapter must avoid accidentally reading its original emitted pair as though it were the experimental field.

Use the validated terminal positions and tick as inputs to the new sampling law.

The sequential engine and direct engine should agree on the new pair if both are eventually extended, but do not change the existing baseline golden outputs.

---

# Part VIII — Next milestones, experiments, and operational handoff

## 33. M7d through M7g roadmap

### M7d: exact reachable alphabet

For each selected field law determine:

- Full color domain per height.
- Actual pair alphabet at the upper rim.
- Dependence on seed budget.
- Reachability at a fixed tick across seeds.
- Reachability at fixed seed across authorized emissions.
- Distinct intermediate surface samples versus authorized outputs.
- Raw phase or parameter kernel multiplicities.
- Quantization-induced collisions.
- Distribution of preimage sizes.
- Whether canonical rank conversion exists.

Do not infer global coverage from a few pretty examples.

Avoid exhaustive 2^32 or 2^64 seed loops; use exact interval, lattice, modular and geometric arguments wherever possible.

### M7e: period and sequence capacity

Compute the temporal period of each field component and the joint state period.

Sample only real landing events at T,2T,... for the relevant mechanical recipe.

Establish the relation between temporal recurrence and sampled recurrence.

Quantization may collapse distinct phases and shorten observable periods.

Count distinct pairs, duplicate samples and multiplicity histograms per seed.

Determine whether there is any remaining half-period swap or other symmetry.

Prove exact family count for prefixes and arbitrary selected indices when possible.

For multiple phase dimensions, the old one-dimensional boundary union proof may no longer apply.

A two-dimensional parameter domain may be partitioned by families of translated lines or inequalities rather than one-dimensional arcs.

Check whether the same target vector can appear in multiple disconnected cells; if so, counting cells is not automatically counting distinct sequences.

Measure saturation as prefix length grows, not just theoretical maximum from seed bit width.

Keep seed count and distinct output count separate.

### M7f: individual and joint inverse

For each reachable target pair return a witness seed and, if tractable, the complete set or compact description of compatible seeds.

Given a seed, find all matching indices over one emission period.

Given several target pairs at specified indices, solve joint constraints rather than selecting a new seed for each.

A single-point constructive inverse does not prove joint sequence inversion.

Test invalid colors, unreachable targets, overflow, empty constraints, duplicate constraints and wrapping boundaries.

Use exact arithmetic; any approximate solver must not report false reachability.

If a solver returns an approximate candidate, always verify it by forward generation before treating it as a witness.

If the exact feasible set is too complicated, document the limitation and preserve the simpler fixed-v1 alternative.

### M7g: comparison and decision

Compare each accepted candidate against fixed-v1 with identical mechanics and comparable seed budgets.

Measure reachable alphabet, sequence capacity at various lengths, saturation, inversion complexity, inverse runtime, index memory, model parameter bits and generated output costs.

Compare raw sampling and direct emission workloads separately.

Record timing environment and sample variability.

Do not claim a compression improvement based only on more pair possibilities.

Decide whether to retain, revise or reject the candidate before beginning independent-file experiments.

## 34. Later independent-data research, deliberately not current patch

After M7 mathematics, define a small controlled codec experiment before launching a large text optimization search.

The following ladder is a proposal for a later stage, not authorization to resume the legacy optimizers now.

### Level 1 — structured external fixtures

Use externally specified data that does not come from the tested generator: constant runs, alternating bytes, short periodic patterns, simple arithmetic progressions, repeated blocks, deterministic structured text.

Keep generator-native fixtures as positive controls, but do not let them be the only input.

Record exact input bytes and hashes before model selection.

Freeze the training and held-out sets before tuning.

### Level 2 — short independent text and binary fixtures

Choose short text samples and independently generated binary data.

Measure total descriptor sizes, encoding time, decoding time and exact output hashes.

Use both favorable and unfavorable examples, including high-entropy negative controls.

Do not expect a lossless codec to shrink random data universally.

### Level 3 — sequence mapping experiments

Explore a small number of general reversible mappings into field ranks or ordered rank pairs.

Check whether consecutive shared-seed constraints become feasible at useful rates.

Avoid comparing a fixed-v1 direct mapping with a target-specific hand-tuned mapping unless the latter's cost is included.

Distinguish one-pair witnesses from an economically describable sequence.

Test independently selected multi-byte messages exhaustively at small lengths when feasible.

### Level 4 — model/selector/correction tradeoff

If exact shared-seed matching is rare, explore how much correction is required.

Record the cost of seed, recipe, block lengths, index lists, schedules, residuals and headers.

A sparse correction scheme may be worthwhile if its reduction pays for the model cost.

Do not resume dense retained materialization disguised as a mathematical law.

An ordinary transform or entropy coder can be used as a later comparison or component, but its bytes and role must be disclosed.

### Level 5 — competitive baselines

Use source byte size, simple run-length or periodic baselines, gzip and zstd where available, and a suitable alternative for each data type.

Record tool versions and options, including format headers and integrity fields.

Compare complete final artifacts under the same lossless requirement.

If the reference native streams are so simple that a repeat-pattern representation is sufficient, report that comparison too.

Compression of native output is a useful proof of generator closure, not a competitive result by itself.

### Level 6 — generalization and stop criteria

Test held-out files not used in model tuning.

Measure whether any gains survive the cost of the added model and parameters.

If a new field only improves an in-sample example or increases runtime with no net byte gain, report it and reconsider.

Do not scale to the full Genesis objective until smaller independent tests show reproducible useful gains.

Maintain a negative-results register; failed hypotheses narrow the research space.

## 35. Remaining risks and open questions

| Risk / unknown | Mitigation |
|---|---|
| New field overfits vision assumptions | Document provisional laws and user corrections |
| New code overwrites fixed-v1 | Separate model identity and golden regression |
| More colors mistaken for more information | Exact domain/cardinality accounting |
| Pair coverage mistaken for sequence coverage | Joint inversion and sequence count |
| Seed kernel ignored | Explicit modular kernel/parity proofs |
| Nominal period mistaken for observable period | Analyze quantized outputs and actual cadence |
| Larger parameter budget hidden | Count all variable seed/law bits |
| Brute-force search becomes prohibitive | Constructive inverse, lattice methods, bounded tests |
| Candidate has discontinuities | Analyze seam and signed rounding |
| Float dependence enters core | Integer arithmetic and exact test vectors |
| Legacy auto-fixes cause regressions | Keep patch scope and format only changed files |
| Source bundle stale | Request and inspect latest source before edits |
| Evidence lost from /tmp | Copy to dedicated evidence directory |
| Native ratio misrepresented | Explicit source class and standalone proof |
| Old Genesis results mixed with new | Separate historical ledger |
| Visual fidelity unresolved | Deferred read-only renderer and user review |
| Cross-platform determinism untested | Future independent host/build checks |
| Decoder malformed input or resource abuse | Checked sizes, limits and malformed tests |
| Checksum absent in current formats | Disclose; future integrity design if warranted |
| Output write failure leaves partial file | Document current behavior; atomic output later |
| Session context lost | Use this handoff plus fresh codebundle |

### Original-vision questions still open

- Exact tangency and release geometry outside the reference model.
- Original number of free and lockstep turns.
- Exact upper landing orientation and direction.
- Whether each dot changes visually during ascent or only at the rim.
- Nature of the color waves, their frequencies and amplitudes.
- Whether the hum has a mathematical role.
- What happens to the dots after upward departure.
- Whether reset and global time continuity match the original account.

The accepted reference is sufficient for mathematical experiments; none of these questions authorizes inventing details and attributing them to the user.

## 36. Closeout actions before starting another patch

The last user message before this handoff asks for comprehensive carryover notes, not new Rust implementation.

M7a tests are already green.

The remaining tasks are administrative.

### Preserve M7a evidence

The following script is a proposed user-run operation; it has not been executed on the user's Mac in the preparation of these notes.

It copies the two reported temporary logs without overwriting existing evidence, confirms identical copies, and updates the pending status line only if that exact old status remains.

If a temporary directory no longer exists, it fails before changing the documentation; rerun the targeted/full tests to regenerate evidence or use the saved transcripts, labeled accordingly.

Do not alter or replace the M6 baseline evidence.

Paste the whole block into Terminal:

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
src1=/tmp/k8dnz-m7a.XRtOuy/characterization.txt
src2=/tmp/k8dnz-m7a-workspace.ix9D4e/workspace-tests.txt
dest=docs/vision-evidence-m7a
test -f "$src1"
test -f "$src2"
mkdir -p "$dest"
cp -n "$src1" "$dest/characterization.txt"
cp -n "$src2" "$dest/workspace-tests.txt"
cmp "$src1" "$dest/characterization.txt"
cmp "$src2" "$dest/workspace-tests.txt"
grep -q 'test result: ok. 6 passed; 0 failed;' "$dest/characterization.txt"
awk '/^test result:/ {p+=$4; f+=$6; i+=$8} END {printf "TOTAL passed=%d failed=%d ignored=%d\n",p,f,i; if(p!=358 || f!=0 || i!=1) exit 1}' "$dest/workspace-tests.txt"
file=docs/vision-field-m7a.md
old='Status: Mathematical specification; regression pending'
new='Status: Verified; 6 isolated tests and 358 workspace tests passed; 0 failures; 1 benchmark intentionally ignored'
if grep -Fxq "$old" "$file"; then
    backup=$(mktemp -d /tmp/k8dnz-m7a-doc.XXXXXX)
    cp "$file" "$backup/original.md"
    awk -v old="$old" -v new="$new" '$0==old {$0=new} {print}' "$file" > "$backup/updated.md"
    cp "$backup/updated.md" "$file"
    echo "Document backup: $backup/original.md"
else
    grep '^Status:' "$file"
fi
ls -lh "$dest"
shasum -a 256 "$file" "$dest/characterization.txt" "$dest/workspace-tests.txt"
BASH
```

The workspace evidence file contains the direct Cargo output only, not necessarily the terminal's subsequent duplicated summary and evidence directory lines. That is why the script sums its `test result:` lines rather than expecting the `TOTAL` line to be inside the log file.

The current local state may already contain preserved copies; the script will not overwrite differing files.

If the status line has already been updated, inspect its current meaning rather than replacing it blindly.

### Generate a fresh codebundle

The last supplied codebundle is post-M4 and is too old to use as the complete source of M7a.

Before using the generator, inspect the existing script and invocation conventions; do not assume an undocumented output argument.

```bash
cd /Users/mymac/Desktop/K8DNZ
sed -n '1,180p' scripts/make_codebundle.sh
```

Use the supported invocation shown by the actual script. The script was previously used to produce the supplied codebundle.

Verify that the resulting bundle includes `capacity.rs`, `representation.rs`, `sequence.rs`, `descriptor.rs`, `vision_repr.rs`, `vision_bench.rs` and `vision_field_characterization.rs`.

If docs and evidence are excluded by its filter, provide `docs/vision-math-v1.md` and `docs/vision-field-m7a.md` separately or alongside the codebundle.

No Git command is supplied here; the user can commit/push manually if desired.

## 37. Startup checks for the next session

Do not start by recreating P1–M7a.

Review this handoff, the fresh codebundle, updated build plan and any newest terminal evidence.

Use `head`/`tail` or exact source inspection before proposing changes.

A quick local baseline command (user-run):

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
rustc --version
cargo --version
find crates/k8dnz-core/src/vision -type f | sort
find crates/k8dnz-core/tests -name 'vision*' -type f | sort
ls -l crates/k8dnz-cli/src/bin/vision*.rs
ls -l docs/vision*.md
cargo test -p k8dnz-core --test vision_field_characterization
BASH
```

Expected latest isolated result: six passing M7a tests, zero failures.

If the local baseline differs from the verified evidence, investigate before designing the next patch.

If the current source and prior notes differ, prefer the live source and reconcile the notes.

Do not automatically run cargo clean; the last full build already succeeded from a clean environment.

### Targeted regression after a future field research patch

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --lib vision
cargo test -p k8dnz-core --test vision_cycle
cargo test -p k8dnz-core --test vision_field_characterization
cargo test -p k8dnz-cli --test vision_cli
cargo test -p k8dnz-core --test cadence_ticks_stable --test golden_stream
BASH
```

Run the new M7b isolated suite separately once its name and code are established.

### Full workspace evidence procedure

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
proof=$(mktemp -d /tmp/k8dnz-next-workspace.XXXXXX)
cargo test --workspace 2>&1 | tee "$proof/workspace-tests.txt"
awk '/^test result:/ {p+=$4; f+=$6; i+=$8} END {printf "TOTAL passed=%d failed=%d ignored=%d\n",p,f,i}' "$proof/workspace-tests.txt"
echo "Evidence directory: $proof"
BASH
```

The current baseline is 358. A new patch's passing total should account for newly added tests, not arbitrarily assume the count stays constant.

### Reference stream checksum command

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
proof=$(mktemp -d /tmp/k8dnz-reference.XXXXXX)
cargo run -q -p k8dnz-cli --bin vision -- --pairs 16 --seed 0 --raw > "$proof/ref.rgb"
test "$(wc -c < "$proof/ref.rgb" | tr -d '[:space:]')" = 96
expected=e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
actual=$(shasum -a 256 "$proof/ref.rgb" | awk '{print $1}')
test "$actual" = "$expected"
echo "$actual"
echo "Evidence directory: $proof"
BASH
```

### Minimal standalone descriptor regression

This user-run reproduction assumes the existing command syntax described earlier. It builds release binaries and uses fresh directories to prevent overwriting output files.

```bash
cd /Users/mymac/Desktop/K8DNZ
bash <<'BASH'
set -euo pipefail
unset UPDATE_GOLDENS
cargo build --release -p k8dnz-cli --bin vision --bin vision_repr
root=$(pwd)
case "${CARGO_TARGET_DIR:-target}" in
    /*) target_dir=${CARGO_TARGET_DIR:-target} ;;
    *) target_dir="$root/${CARGO_TARGET_DIR:-target}" ;;
esac
proof=$(mktemp -d /tmp/k8dnz-standalone.XXXXXX)
mkdir "$proof/encoder" "$proof/decoder"
cp "$target_dir/release/vision" "$proof/encoder/"
cp "$target_dir/release/vision_repr" "$proof/encoder/"
cp "$target_dir/release/vision_repr" "$proof/decoder/"
(cd "$proof/encoder" && ./vision --pairs 16 --seed 0 --raw > source.rgb && ./vision_repr encode-sequence fixed source.rgb sequence.k8s)
printf 'K8DNZ\000\377' > "$proof/encoder/source.bin"
(cd "$proof/encoder" && ./vision_repr encode-timing source.bin timing.k8t)
cp "$proof/encoder/sequence.k8s" "$proof/decoder/"
cp "$proof/encoder/timing.k8t" "$proof/decoder/"
(cd "$proof/decoder" && env -i PATH=/usr/bin:/bin ./vision_repr decode sequence.k8s rebuilt.rgb 96)
(cd "$proof/decoder" && env -i PATH=/usr/bin:/bin ./vision_repr decode timing.k8t rebuilt.bin 7)
cmp "$proof/encoder/source.rgb" "$proof/decoder/rebuilt.rgb"
cmp "$proof/encoder/source.bin" "$proof/decoder/rebuilt.bin"
wc -c "$proof/encoder/source.rgb" "$proof/decoder/sequence.k8s" "$proof/decoder/rebuilt.rgb"
wc -c "$proof/encoder/source.bin" "$proof/decoder/timing.k8t" "$proof/decoder/rebuilt.bin"
shasum -a 256 "$proof/encoder/source.rgb" "$proof/decoder/rebuilt.rgb" "$proof/encoder/source.bin" "$proof/decoder/rebuilt.bin"
echo "Evidence directory: $proof"
BASH
```

The commands assume Cargo's target directory is the default or explicitly provided via CARGO_TARGET_DIR. If local Cargo configuration specifies another target location, inspect cargo metadata or the build output and adapt the path.

This is a proposed rerun script assembled from prior verified commands; do not label it executed unless the user runs it.

## 38. End-of-patch evidence template for future sessions

Use one record per patch:

```text
PATCH_ID=
DATE_LOCAL=
REFERENCE_MODEL=
EXPERIMENTAL_MODEL=
SOURCE_SNAPSHOT=
STATUS=proposed|implemented|verified|rejected
USER_DECISIONS=
PROVISIONAL_ASSUMPTIONS=
NEW_FILES=
CHANGED_FILES=
DEPENDENCY_CHANGES=
MATH_CLAIMS=
PROOF_DOMAINS=
ORACLE_METHOD=
ISOLATED_TESTS_PASSED=
ISOLATED_TESTS_FAILED=
WORKSPACE_PASSED=
WORKSPACE_FAILED=
WORKSPACE_IGNORED=
GOLDEN_HASH=
DESCRIPTOR_BYTES=
RECONSTRUCTED_BYTES=
BYTE_EQUALITY=
TIMING_ENVIRONMENT=
BENCHMARK_METHOD=
EVIDENCE_PATHS=
NEGATIVE_RESULTS=
KNOWN_LIMITATIONS=
NEXT_ACTION=
```

Do not fill a blank with a guessed fact.

When a future test fails, preserve its original log and a separate corrected log.

When a hypothesis fails, document the exact domain in which it failed.

When a new mathematical law is introduced, describe why its extra degrees of freedom are useful and what they cost.

When a field is selected, make the version identifier unambiguous.

When a source bundle is generated, note its date and whether it includes the latest patch.

## 39. Important final direction

The session ended at a clean milestone for good reason.

Do not start M7b by tuning hundreds of field knobs or fitting Genesis.

Start with the exact integer wave mathematics, prove the relationships, independently check the candidate, and decide whether it merits a separate implementation.

Preserve fixed-v1 as a permanent reference. It is the comparison oracle and verified baseline for future research.

The original objective remains to investigate whether the Cadence mechanism can economically describe existing information, not to manufacture impressive ratios on its own output.

---

# Part IX — Archived M1–M4 technical reference from the preceding handoff

The following excerpts preserve the earlier handoff's detailed source contracts, reference trajectories, mathematical derivations, and verification history. They are included for continuity rather than as current next-action instructions.

All references to a future M5, pending capacity work, older file maps, or older test totals are historical. Parts I–VIII override those status statements. The archive is not an installation script; do not overwrite current files with old code or revert the math exports.

The excerpts originate in `Pasted text(7).txt` (December 12 M4 carryover). Original section numbering is retained so references to earlier sections remain intelligible. The title of each excerpt preserves its original number.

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

---

# Part X — Selected original terminal evidence

These are source excerpts, not fresh test executions. Duplicate benchmark-summary printouts are not counted as separate measurements. For full logs, use the source filenames in Part I or the repository evidence copies.

## 40. M6 release benchmark, actual output

Source: `Pasted text(20261213-045247).txt`, actual benchmark run (not the repeated summary).

```text
test vision_m6_benchmark ... M6_BENCHMARK_BEGIN
seed=305419896
repeats=5
arch=x86_64
os=macos
GENERATION recipe=fixed emissions=10000 ticks=2560000
BENCH name=fixed_state_machine operations=10000 repeats=5 median_ns=41255897 min_ns=41225805 max_ns=41572645 ns_per_op=4125
BENCH name=fixed_closed_form operations=10000 repeats=5 median_ns=581701 min_ns=580198 max_ns=679838 ns_per_op=58
COMPARE name=fixed_generation baseline_ns=41255897 mathematical_ns=581701 speedup_x1000=70922
BENCH name=fixed_distant_emissions operations=4096 repeats=5 median_ns=249784 min_ns=249711 max_ns=259660 ns_per_op=60
VERIFY generation=fixed exact=true distant_indices=4096
GENERATION recipe=shifted emissions=10000 ticks=2550000
BENCH name=shifted_state_machine operations=10000 repeats=5 median_ns=41187333 min_ns=41136007 max_ns=41365957 ns_per_op=4118
BENCH name=shifted_closed_form operations=10000 repeats=5 median_ns=583334 min_ns=583042 max_ns=593561 ns_per_op=58
COMPARE name=shifted_generation baseline_ns=41187333 mathematical_ns=583334 speedup_x1000=70606
BENCH name=shifted_distant_emissions operations=4096 repeats=5 median_ns=246310 min_ns=245965 max_ns=261301 ns_per_op=60
VERIFY generation=shifted exact=true distant_indices=4096
BENCH name=fixed_inverse_scan operations=128 repeats=5 median_ns=117620 min_ns=114799 max_ns=179715 ns_per_op=918
BENCH name=fixed_inverse_modular operations=128 repeats=5 median_ns=12350 min_ns=12082 max_ns=15251 ns_per_op=96
COMPARE name=fixed_inverse baseline_ns=117620 mathematical_ns=12350 speedup_x1000=9523
VERIFY inverse=fixed exact=true period=16 queries=128 scanned_candidates=2048 reachable_targets=1 matching_indices=1
BENCH name=shifted_inverse_scan operations=128 repeats=5 median_ns=28891418 min_ns=28850170 max_ns=29409450 ns_per_op=225714
BENCH name=shifted_inverse_modular operations=128 repeats=5 median_ns=28627 min_ns=27750 max_ns=33073 ns_per_op=223
COMPARE name=shifted_inverse baseline_ns=28891418 mathematical_ns=28627 speedup_x1000=1009236
VERIFY inverse=shifted exact=true period=4096 queries=128 scanned_candidates=524288 reachable_targets=128 matching_indices=342
BENCH name=fixed_joint_grid_scan operations=4100 repeats=5 median_ns=383069 min_ns=382870 max_ns=383305 ns_per_op=93
BENCH name=fixed_joint_intersection_grid operations=4100 repeats=5 median_ns=18006 min_ns=17871 max_ns=18270 ns_per_op=4
COMPARE name=fixed_joint_grid baseline_ns=383069 mathematical_ns=18006 speedup_x1000=21274
VERIFY joint=fixed exact_on_grid=true constraints=8 grid_candidates=4100 matching_grid_seeds=3 exact_domain_seed_count=350896 spans=1
BENCH name=shifted_joint_grid_scan operations=4100 repeats=5 median_ns=388786 min_ns=386464 max_ns=460112 ns_per_op=94
BENCH name=shifted_joint_intersection_grid operations=4100 repeats=5 median_ns=26622 min_ns=24309 max_ns=30563 ns_per_op=6
COMPARE name=shifted_joint_grid baseline_ns=388786 mathematical_ns=26622 speedup_x1000=14603
VERIFY joint=shifted exact_on_grid=true constraints=16 grid_candidates=4100 matching_grid_seeds=3 exact_domain_seed_count=475628 spans=1
BENCH name=fixed_sequence_index_build operations=1 repeats=5 median_ns=1354 min_ns=1296 max_ns=1454 ns_per_op=1354
BENCH name=fixed_sequence_unrank operations=4096 repeats=5 median_ns=2841298 min_ns=2454139 max_ns=3006245 ns_per_op=693
BENCH name=fixed_sequence_rank operations=4096 repeats=5 median_ns=276789 min_ns=206449 max_ns=428222 ns_per_op=67
VERIFY sequence=fixed exact=true length=8 selectors=12240 selector_bits=14 queries=4096 boundary_classes=8 logical_base_bytes=32 inline_index_bytes=96
BENCH name=shifted_sequence_index_build operations=1 repeats=5 median_ns=277470 min_ns=243240 max_ns=300745 ns_per_op=277470
BENCH name=shifted_sequence_unrank operations=256 repeats=5 median_ns=52834979 min_ns=37193460 max_ns=99109149 ns_per_op=206386
BENCH name=shifted_sequence_rank operations=256 repeats=5 median_ns=1618001 min_ns=1607569 max_ns=1756888 ns_per_op=6320
VERIFY sequence=shifted exact=true length=2048 selectors=3133440 selector_bits=22 queries=256 boundary_classes=2048 logical_base_bytes=8192 inline_index_bytes=96
BENCH name=fixed_descriptor_encode operations=4096 repeats=5 median_ns=1635920 min_ns=1529108 max_ns=2015601 ns_per_op=399
BENCH name=fixed_descriptor_decode operations=4096 repeats=5 median_ns=227181 min_ns=224828 max_ns=266568 ns_per_op=55
VERIFY descriptor=fixed exact=true source_bytes=24576 descriptor_bytes=15 accounted_bits=120
BENCH name=shifted_descriptor_encode operations=4096 repeats=5 median_ns=1789431 min_ns=1724177 max_ns=1879600 ns_per_op=436
BENCH name=shifted_descriptor_decode operations=4096 repeats=5 median_ns=604233 min_ns=592478 max_ns=745551 ns_per_op=147
VERIFY descriptor=shifted exact=true source_bytes=24576 descriptor_bytes=16 accounted_bits=128
BENCH name=timing_descriptor_encode operations=4096 repeats=5 median_ns=60840 min_ns=60552 max_ns=64859 ns_per_op=14
BENCH name=timing_descriptor_decode operations=4096 repeats=5 median_ns=312290 min_ns=309752 max_ns=453030 ns_per_op=76
VERIFY descriptor=timing exact=true source_bytes=4096 descriptor_bytes=6156 accounted_bits=49248
M6_BENCHMARK_COMPLETE
ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.08s

        1.50 real         1.01 user         0.00 sys
             2244608  maximum resident set size
                   0  average shared memory size
                   0  average unshared data size
                   0  average unshared stack size
                 828  page reclaims
                   0  page faults
                   0  swaps
                   0  block input operations
                   0  block output operations
                   0  messages sent
                   0  messages received
                   0  signals received
                   0  voluntary context switches
                 596  involuntary context switches
          6330301461  instructions retired
          2640297492  cycles elapsed
             1622016  peak memory footprint
```

## 41. M5d standalone output, actual sizes and hashes

Source: `Pasted text(20261213-043446).txt`.

```text
vision_repr: OutputLimitExceeded

DESCRIPTOR HEX
00000000: 4b 38 53 31 00 10 00 00 00 00 00 00 00 00 00     K8S1...........
00000000: 4b 38 54 31 07 00 00 00 00 00 00 00 20 a2 47 27  K8T1........ .G'
00000010: 40 08 03 50 65 44 30                             @..PeD0

EXACT FILE SIZES
      96 /tmp/k8dnz-m5d.yP8MrD/encoder/source.rgb
      15 /tmp/k8dnz-m5d.yP8MrD/decoder/sequence.k8s
      96 /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.rgb
     207 total
       7 /tmp/k8dnz-m5d.yP8MrD/encoder/source.bin
      23 /tmp/k8dnz-m5d.yP8MrD/decoder/timing.k8t
       7 /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.bin
      37 total

RECONSTRUCTION HASHES
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6  /tmp/k8dnz-m5d.yP8MrD/encoder/source.rgb
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6  /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.rgb
07d33db9f36409c99e3e4c048b39cedccd016fa3bdaaf952b030635a89649967  /tmp/k8dnz-m5d.yP8MrD/encoder/source.bin
07d33db9f36409c99e3e4c048b39cedccd016fa3bdaaf952b030635a89649967  /tmp/k8dnz-m5d.yP8MrD/decoder/rebuilt.bin

M5D STANDALONE RECONSTRUCTION PASSED
Proof directory: /tmp/k8dnz-m5d.yP8MrD
```

## 42. M7a full workspace core vision unit results

Source: `Pasted text(20261213-184043).txt`.

This is the actual core library test block, retained to identify the specific tests and their outcomes. Its 96 successful executions are already included in the total 358.

```text
     Running unittests src/lib.rs (target/debug/deps/k8dnz_core-77c2a26f1f8f9624)

running 96 tests
test signal::rgb_emit::tests::backends_differ_on_some_emission ... ok
test vision::dynamics::tests::vision_clock_overflow_preserves_state ... ok
test vision::dynamics::tests::vision_invalid_recipes_are_rejected ... ok
test vision::dynamics::tests::vision_accepts_both_upper_diameter_orientations ... ok
test vision::dynamics::tests::vision_off_axis_rim_miss_is_terminal ... ok
test vision::dynamics::tests::vision_lower_window_wraps_and_checks_both_points ... ok
test vision::dynamics::tests::vision_shift_both_starts_moves_emission_one_tick_earlier ... ok
test vision::dynamics::tests::vision_shift_only_a_misses_entire_free_period ... ok
test vision::dynamics::tests::vision_reset_preserves_landing_record_and_clock ... ok
test vision::emission::tests::vision_emission_does_not_invent_invalid_colors ... ok
test vision::emission::tests::vision_emission_preserves_dot_identity ... ok
test vision::emission::tests::vision_emission_reference_first_pair ... ok
test vision::field::tests::vision_field_handles_maximum_integer_inputs ... ok
test vision::field::tests::vision_field_height_and_brightness ... ok
test vision::field::tests::vision_field_rejects_invalid_height ... ok
test vision::field::tests::vision_field_six_sector_boundaries ... ok
test vision::field::tests::vision_field_time_period_is_exact ... ok
test vision::field::tests::vision_field_wraps_without_discontinuity_in_phase ... ok
test vision::field::tests::vision_field_opposite_colors_are_complementary ... ok
test vision::math::alignment::tests::vision_alignment_initial_contact_uses_positive_tick ... ok
test vision::math::alignment::tests::vision_alignment_incompatible_contacts ... ok
test vision::math::alignment::tests::vision_alignment_near_maximum_period ... ok
test vision::math::alignment::tests::vision_alignment_rejects_invalid_recipe ... ok
test vision::math::alignment::tests::vision_alignment_reference_recipe ... ok
test vision::math::alignment::tests::vision_alignment_unreachable_individual_contact ... ok
test vision::math::alignment::tests::vision_alignment_stationary_cases ... ok
test vision::math::capacity::tests::vision_capacity_empty_constraints ... ok
test vision::math::capacity::tests::vision_capacity_duplicate_and_period_constraints ... ok
test vision::math::capacity::tests::vision_capacity_non_emitting_and_invalid_recipes ... ok
test vision::math::capacity::tests::vision_capacity_impossible_constraints ... ok
test vision::math::capacity::tests::vision_capacity_large_valid_index ... ok
test vision::math::capacity::tests::vision_capacity_prefix_counts ... ok
test vision::math::capacity::tests::vision_capacity_overflow_after_impossible_target ... ok
test vision::math::capacity::tests::vision_capacity_selection_bits ... ok
test vision::math::capacity::tests::vision_capacity_selected_counts ... ok
test vision::math::capacity::tests::vision_capacity_reference_seed_42 ... ok
test vision::math::capacity::tests::vision_capacity_wrapping_interval ... ok
test vision::math::capacity::tests::vision_capacity_shifted_recipe ... ok
test vision::math::closed_form::tests::vision_closed_form_billionth_emission ... ok
test vision::math::closed_form::tests::vision_closed_form_clock_boundary ... ok
test vision::math::closed_form::tests::vision_closed_form_impossible_alignment ... ok
test vision::math::closed_form::tests::vision_closed_form_long_orbit ... ok
test vision::math::closed_form::tests::vision_closed_form_rejects_invalid_recipe ... ok
test vision::math::closed_form::tests::vision_closed_form_shifted_contact ... ok
test vision::math::closed_form::tests::vision_closed_form_swapped_landing ... ok
test vision::math::closed_form::tests::vision_closed_form_terminal_rim_miss ... ok
test vision::math::descriptor::tests::vision_descriptor_empty_and_wrap ... ok
test vision::math::closed_form::tests::vision_closed_form_reference_trajectory ... ok
test vision::math::descriptor::tests::vision_descriptor_malformed_sequence ... ok
test vision::math::descriptor::tests::vision_descriptor_fixed_sequence ... ok
test vision::math::descriptor::tests::vision_descriptor_malformed_timing ... ok
test vision::math::descriptor::tests::vision_descriptor_output_limits ... ok
test vision::math::alignment::tests::vision_alignment_matches_motion_engine ... ok
test vision::math::descriptor::tests::vision_descriptor_unreachable_sequence ... ok
test vision::math::inverse::tests::vision_inverse_all_rank_boundaries ... ok
test vision::math::inverse::tests::vision_inverse_clock_boundary ... ok
test vision::dynamics::tests::vision_grid16_matches_independent_modular_equations ... ok
test vision::math::inverse::tests::vision_inverse_invalid_pairs ... ok
test vision::math::inverse::tests::vision_inverse_reference_recipe ... ok
test vision::math::capacity::tests::vision_capacity_shifted_boundary_count ... ok
test vision::math::descriptor::tests::vision_descriptor_timing_ledger ... ok
test vision::math::inverse::tests::vision_inverse_shifted_recipe ... ok
test vision::math::inverse::tests::vision_inverse_unreachable_and_non_emitting ... ok
test vision::math::inverse::tests::vision_inverse_wrapping_seed_interval ... ok
test vision::math::period::tests::vision_period_collision_is_not_repetition ... ok
test vision::math::descriptor::tests::vision_descriptor_shifted_sequence ... ok
test vision::math::period::tests::vision_period_integer_boundaries ... ok
test vision::math::period::tests::vision_period_non_emitting_recipes ... ok
test vision::math::period::tests::vision_period_reference_recipe ... ok
test vision::math::period::tests::vision_period_equivalent_cycle_durations ... ok
test vision::math::period::tests::vision_period_seed_and_landing_symmetry ... ok
test vision::math::period::tests::vision_period_repeats_beyond_first_period ... ok
test vision::math::period::tests::vision_period_shifted_recipe_full_alphabet ... ok
test vision::math::representation::tests::vision_representation_all_byte_pairs ... ok
test vision::math::representation::tests::vision_representation_exact_size_accounting ... ok
test vision::math::inverse::tests::vision_inverse_seed_boundaries ... ok
test vision::math::representation::tests::vision_representation_malformed_descriptors ... ok
test vision::math::representation::tests::vision_representation_exact_timing_addresses ... ok
test vision::math::representation::tests::vision_representation_single_byte_shared_seed ... ok
test vision::math::representation::tests::vision_representation_structured_fixtures ... ok
test vision::math::alignment::tests::vision_alignment_exhaustive_grid16 ... ok
test vision::math::period::tests::vision_period_all_power_of_two_periods ... ok
test vision::math::sequence::tests::vision_sequence_empty_prefix ... ok
test vision::math::sequence::tests::vision_sequence_large_prefix_direct_access ... ok
test vision::math::sequence::tests::vision_sequence_non_emitting_and_overflow ... ok
test vision::math::sequence::tests::vision_sequence_prefix_saturation ... ok
test vision::math::sequence::tests::vision_sequence_rejects_unreachable_targets ... ok
test vision::math::sequence::tests::vision_sequence_all_sampled_periods ... ok
test vision::math::sequence::tests::vision_sequence_wrapping_class ... ok
test vision::math::closed_form::tests::vision_closed_form_generalized_grid ... ok
test vision::math::capacity::tests::vision_capacity_reference_boundary_oracle ... ok
test vision::math::representation::tests::vision_representation_all_two_byte_messages ... ok
test vision::math::inverse::tests::vision_inverse_exhaustive_periods ... ok
test vision::math::representation::tests::vision_representation_two_byte_shared_seed_limits ... ok
test vision::math::sequence::tests::vision_sequence_all_reference_selectors ... ok
test vision::math::sequence::tests::vision_sequence_shifted_boundary_oracle ... ok

test result: ok. 96 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.98s
```

## 43. M7a integration results and final summary

Source: same final workspace log.

```text
     Running tests/vision_bench.rs (target/debug/deps/vision_bench-d937fc51ab26e37f)

running 1 test
test vision_m6_benchmark ... ignored, explicit release-mode benchmark

test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/vision_cycle.rs (target/debug/deps/vision_cycle-3a8e3095468e4391)

running 8 tests
test geometry_preserves_exact_fractional_sections ... ok
test equal_local_phases_at_tick_96_do_not_release ... ok
test equal_local_phases_at_tick_32_do_not_release ... ok
test half_turn_seed_swaps_colors_without_changing_timing ... ok
test reference_cycle_matches_every_free_and_climb_position ... ok
test replay_is_exact_and_seed_does_not_change_motion ... ok
test emission_colors_match_independent_surface_samples ... ok
test seventeen_cycles_preserve_motion_and_field_period ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/vision_field_characterization.rs (target/debug/deps/vision_field_characterization-c2c43f9f7399bf15)

running 6 tests
test vision_field_reference_climb_brightness ... ok
test vision_field_height_alias ... ok
test vision_field_antipodal_temporal_symmetry ... ok
test vision_field_phase_time_seed_equivalence ... ok
test vision_field_exact_temporal_coverage ... ok
test vision_field_exact_surface_alphabet ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.62s
WORKSPACE TEST SUMMARY
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 34 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 55 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.41s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 55 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.43s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 34 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.83s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 3.22s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 10.87s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 29.69s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.58s
test result: ok. 96 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.98s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.06s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.13s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.12s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.04s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.62s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
TOTAL passed=358 failed=0 ignored=1

Evidence directory: /tmp/k8dnz-m7a-workspace.ix9D4e
```

---

# Part XI — Handoff integrity and final limitations

## 44. Source snapshot fingerprints

The following hashes are calculated from the actual supplied attachment bytes during handoff preparation. They identify these archived inputs only, not the current live repository or a Git commit. Filenames and whitespace may differ when re-exported through chat.

```text
273306fbb1f7019e75654cfd023e5634c86ff1459b566dcf5034a567e8cf813a  UPDATED_BUILDPLAN.MD
273306fbb1f7019e75654cfd023e5634c86ff1459b566dcf5034a567e8cf813a  UPDATED_BUILDPLAN(2).MD
fa399f4739e2e6ef0cb5995fa775a66c248cd406a55b976e13710a690d39029f  codebundle.md
fa399f4739e2e6ef0cb5995fa775a66c248cd406a55b976e13710a690d39029f  codebundle(2).md
510369110aa5a6803d59c48ebb0c495feed5ea87aaaf84d0177615f27c9adc7a  Pasted text(7).txt
f9933aa97a1eced4fb76ae732cd53cb4f54947bd66cbbed52e1ba1d65d318775  Pasted text(8).txt
a2ce693a9c5ddff77e582cd7ad8f7b2ba658376ba70582a2c2c9a4bc36bc2daf  Pasted text(9).txt
94997daf3215f5eaacdc3b4155c765c59f86a2a5973fb304275998a0f86b5d28  Pasted text(10).txt
c91a511a988a820e4c756dafa7b9a9df0462c6d2e15a25c3c55f677d410793cf  Pasted text(20261213-043446).txt
bcb4dff17886c1bbaee711514d63bfa1ac7574d44cbdd1f94b4c94444bad4786  Pasted text(20261213-045247).txt
f25bbe817dd5e8610a6a2475fb781e393c3ea0146a69861da2dde9e64395e946  Pasted text(20261213-045801).txt
c7e9217da7becb266e75b29b210f546ae4fed6915b79d23f0e69f466a455b354  Pasted text(20261213-184043).txt
```

## 45. Disclosure of handoff preparation decisions

This handoff combines a new current-state narrative, exact mathematical derivations, a proposed M7b candidate study and carefully labeled archival excerpts from the preceding handoff and actual terminal logs.

No new project source code was edited or installed in the user's local repository during preparation of these notes.

No new Rust tests were executed in the preparation environment, which did not expose a Rust/Cargo toolchain. The verified results are those observed in the user's actual terminal outputs.

The M7b candidate equations are deductions and proposals, not an implemented or user-approved model.

The proposed operational scripts were not executed on the user's computer. They should be inspected against the fresh source and environment before use.

The latest full source bundle available here precedes M5. The later file/API descriptions reflect the previously supplied implementations and passing logs, not a fresh byte-for-byte inspection of those later files.

The M7a evidence copy and documentation status update are recommended closeout work and have not been observed as completed.

The latest reported GitHub commit precedes M7a. No new commit or push was performed in preparing this document.

The historical excerpts preserve earlier terminology and measurements. Any obsolete next-action or status statement in those excerpts is superseded by the current main sections.

No Python or Git commands were used to assemble the handoff.

## 46. Final session record

```text
PROJECT=K8DNZ
MODEL=fixed-v1
PUBLISHED_CHECKPOINT=c984b5a
LATEST_LOCAL_MILESTONE=M7a
WORKSPACE_PASSED=358
WORKSPACE_FAILED=0
WORKSPACE_IGNORED=1
M7A_ISOLATED_PASSED=6
M7A_SURFACE_ALPHABET=147072
M7A_UPPER_EMISSION_ALPHABET=1530
M7A_EVIDENCE=/tmp/k8dnz-m7a.XRtOuy
WORKSPACE_EVIDENCE=/tmp/k8dnz-m7a-workspace.ix9D4e
NEXT=M7b mathematical wave characterization
FIXED_V1=preserve unchanged
P4_VISUAL=deferred
GENERAL_COMPRESSION=not demonstrated for new mechanism
LEGACY_EXPERIMENTS=suspended, preserved
```

The next session should begin from this stable reference, review the current source and establish the smallest scientifically useful M7b experiment. Do not lose the important negative results. Do not replace mathematical evidence with visual complexity. Do not confuse a larger alphabet with a smaller description.

**End of carryover.**

### END NOTES - DECEMBER 13 2026 - 13:15 CST

---

# End of consolidated M7d handoff

Current checkpoint: M7d verified, 376 passed / 0 failed / 1 intentionally ignored.

Resume at M7e canonical sequence indexing, after verifying source integrity and obtaining the current source bundle.

No additional code changes were made during preparation of these notes.


### END NOTES - DECEMBER 13 2026 - 15:05 CST

### BEGIN NOTES - DECEMBER 13 2026 - 15:30 CST

This is one of the more interesting mathematical properties we have uncovered in K8DNZ so far. It reveals a **hidden symmetry within our experimental color-field mechanism**, specifically in the relationship between the seed and the emitted color pairs.

The equation

\\[ \boxed{s'=s\oplus\texttt{0x80008000}} \\]

means that for every 32-bit seed \\(s\\), there exists exactly one other seed \\(s'\\) that produces identical underlying hue coordinates at every authorized landing under our two verified `wave-a-v1` recipes.

The symbol \\(\oplus\\) represents the bitwise XOR operation.

## **1. What is special about&#x20;**`0x80008000`**?**

Our 32-bit seed is divided into two 16-bit components:

- **Common component (**\\(u\\)**):** Influences both colors in the same direction.
- **Differential component (**\\(v\\)**):** Influences the two colors in opposite directions.

The mask flips exactly two bits: bit 31 and bit 15. This is equivalent to adding half a turn to each component modulo 65,536.

The mask itself has a decimal value of 2,147,516,416, but its significance is not its numerical magnitude. Its significance is the position of those two bits.

## **2. Try it yourself**

The following interactive calculator demonstrates the seed symmetry.

### **Cadence seed symmetry explorer**

Original seed (hexadecimal)

000000000000000112345678FFFFFFFF

Original seed

# **0x12345678**

Decimal: 305,419,896

Equivalent seed

# **0x9234D678**

Decimal: 2,452,936,312

Original binary representation

Alias binary representation

First emission — fixed-v1

Original seed

A: #FF002CCoord. 63660

C: #C500FFCoord. 52156

Equivalent seed

A: #FF002CCoord. 63660

C: #C500FFCoord. 52156

Identical landing coordinates and colors

Copy equivalent seed

Notice that even though the two seeds can have substantially different numerical values, their emitted colors are identical.

## **3. Why the symmetry exists**

Our experimental field uses the following reduced landing equations:

\\[ x=(\alpha+u+v)\bmod L \\]

\\[ y=(\alpha+u-v+L/2)\bmod L \\]

Where:

| Variable     | Meaning                        |
| ------------ | ------------------------------ |
| \\(L\\)      | 65,536 coordinate positions    |
| \\(u\\)      | Common seed component          |
| \\(v\\)      | Differential seed component    |
| \\(\alpha\\) | Shared field offset at landing |
| \\(x\\)      | Dot A's hue coordinate         |
| \\(y\\)      | Dot C's hue coordinate         |

Now suppose we add half a turn to both seed components.

\\[ u'=u+\frac L2 \\]

\\[ v'=v+\frac L2 \\]

All component arithmetic is modulo \\(L\\).

### **Dot A**

Substitute the modified components into its equation:

\\[ x'=\alpha+ \left(u+\frac L2\right)+ \left(v+\frac L2\right) \\]

Simplify:

\\[ x'=\alpha+u+v+L \\]

The two half turns combine into one complete revolution. Under modular arithmetic, a complete revolution returns us to the original coordinate.

\\[ \boxed{x'=x\pmod L} \\]

### **Dot C**

Perform the same substitution:

\\[ y'=\alpha+ \left(u+\frac L2\right)- \left(v+\frac L2\right)+\frac L2 \\]

The additional half turns cancel each other.

\\[ y'=\alpha+u-v+\frac L2 \\]

Therefore:

\\[ \boxed{y'=y\pmod L} \\]

**Dot A — Reinforcement**

The two shifts combine into a complete turn.

**Dot C — Cancellation**

The two shifts cancel in opposite directions.

Both sides independently return to their original hue coordinates through two different mathematical operations.

## **4. This is what mathematics calls a kernel**

We can express the relationship between the seed components and landing coordinates as a matrix transformation, ignoring the fixed offsets temporarily:

\\[ \begin{pmatrix} x\\\y \end{pmatrix} = \begin{pmatrix} 1&1\\\ 1&-1 \end{pmatrix} \begin{pmatrix} u\\\v \end{pmatrix} \pmod {65536} \\]

The determinant of this matrix is:

\\[ (1)(-1)-(1)(1)=-2 \\]

Because 2 and 65,536 share a common divisor, the matrix is not uniquely invertible over this modular system.

Its kernel consists of exactly two elements:

\\[ \ker(M)= \left\\{ \begin{pmatrix}0\\\0\end{pmatrix}, \begin{pmatrix}32768\\\32768\end{pmatrix} \right\\} \\]

The second element is precisely our hexadecimal mask:

\\[ \texttt{0x80008000} \\]

A kernel describes input changes that produce no change in the transformed output.

This is not a random collision caused by RGB rounding. **The symmetry exists before any color quantization occurs.** It is an exact algebraic property.

## **5. What this means for information capacity**

Raw 32-bit seed domain

# **4,294,967,296**

Group seeds into equivalent pairs

Distinct underlying landing-coordinate states

# **2,147,483,648**

Original seed width

# **32 bits**

Effective coordinate information

# **31 bits**

We have discovered that one bit of our original seed is redundant when describing authorized landing-coordinate sequences.

The shifted-v1 recipe reaches this theoretical maximum of \\(2^{31}\\) distinguishable sequences after 66 emissions.

The fixed-v1 recipe has additional observational equivalences caused by its shorter temporal period and color quantization.

This means that for shifted-v1, a 31-bit canonical selector is sufficient to identify any complete emission sequence within that recipe.

It does not mean we have compressed arbitrary information by one bit. We have eliminated redundancy in our own generator's parameter space.

## **6. Another interesting property — it is perfectly reversible**

Apply the mask once, and you obtain the equivalent seed.

Apply it again, and you recover the original seed.

\\[ s''=(s\oplus m)\oplus m=s \\]

For example:

## **0x12345678**

Original seed

XOR 0x80008000

## **0x9234D678**

Equivalent seed

XOR 0x80008000

## **0x12345678**

Original seed restored

Mathematically, this is called an **involution**: a transformation that is its own inverse.

## **7. Could this lead to something deeper?**

I think there are several worthwhile research implications.

- **Symmetry-based representation:** We may be able to represent more complicated field states through smaller canonical mathematical descriptions.
- **Generalized kernels:** Alternative field equations could possess larger or smaller equivalence classes.
- **Independent information channels:** We could investigate field transformations that remove this redundancy and utilize all 32 seed bits.
- **Higher-dimensional fields:** Additional interacting wave components might produce other useful algebraic relationships.
- **Equivalence-class arithmetic:** Rather than manipulating individual seeds, we could investigate mathematical operations on entire families of observationally equivalent seeds.

One particularly interesting question for M7g is whether we can deliberately design a field whose transformation matrix has an odd determinant. Such a matrix would be invertible modulo a power of two and could eliminate this particular algebraic redundancy.

That alone would not guarantee that the quantized emission sequences distinguish every seed, but it would remove the underlying coordinate-level obstruction.

## **8. An important distinction regarding your original vision**

This symmetry is a property of our provisional color-field mathematics, not necessarily an inherent property of the frustum itself.

Also, the two equivalent seeds need not produce identical colors everywhere on the frustum during the climb. Their equivalence is established at the authorized landing positions.

That raises a fascinating possibility: two different evolving surface-color fields can produce exactly the same sequence of emitted color pairs.

**Different internal field states. Identical observable output. Exact mathematical equivalence.**

I would consider investigating these symmetries a valuable part of M7g before we settle on a final mathematical formulation of the Cadence Algorithm.

### END NOTES - DECEMBER 13 2026 - 15:30 CST