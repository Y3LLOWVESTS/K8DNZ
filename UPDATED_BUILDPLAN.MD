# K8DNZ | Fixed frustum build plan

**Vision v1 · Rust · Design for implementation · December 11, 2026**

**Build one complete, inspectable cycle.** Two dots orbit independently, meet the lower centerline together, spiral in tandem on opposite sides of a fixed frustum, reach the upper centerline and leave as a pair of colors. The cone keeps the same shape, dimensions and position throughout.

### Recommended approach

Use a local `vision/fixed-frustum-v1` branch in the existing K8DNZ repository. Add a small `vision` module to `k8dnz-core` and a `vision` binary to `k8dnz-cli`. Reuse the existing fixed-point turns, circular distance and RGB types. Preserve the existing simulator, tests and experiments unchanged.

### What the first working version must demonstrate

- In the test case, the dots pass two false alignments before reaching both contact points together.
- The transfer preserves position. The dots share one angular motion and remain exactly half a turn apart through the climb.
- At the top, each dot takes its own local surface color. A mistimed arrival produces no pair. One valid arrival produces exactly one ordered pair.
- The same recipe and seed give identical event times and bytes with no target file.

**First deliverable**  
A one-cycle trace you can check by hand, a six-byte color pair and two tests for missed alignment. Verify the motion and the colors before resuming compression research.

### Reading order

Sections 1–3 establish the evidence. Sections 4–8 specify the mechanics and numerical example. Sections 9–13 give the implementation, tests and commands. Sections 14–15 cover visual review and the handoff to later research.

## 01 | What the model must preserve

Your latest clarification governs the geometry. The surface is stationary. A dot at a greater height travels around a larger cross-section that was there all along. Time changes the dots and the surface colors.

### What came from the account

| Feature | Requirement for the reconstruction |
|---|---|
| Setting | Use a black background. The hum was steady, loud and high-pitched. Its role is unknown. |
| Arrangement | A is left, B is central, C is right. Their circumferences match. B is the small lower rim of a single upright truncated cone. |
| Free orbit | A travels counterclockwise and C clockwise at unequal steady rates. Both circle several times before release in the demonstration. |
| Lower alignment | A horizontal centerline was inferred from the motion. The two dots must reach the relevant positions together. Keep that line invisible in the normal view. |
| Tandem motion | Travel upward along the surface with the same angular speed, height and fixed half-turn separation. Keep the identity of each dot. |
| Color | The surface has changing, orderly waves of color. The two places reached at the same time determine the pair. |
| Top and departure | Both dots reach the upper centerline, stop spiraling, take the local colors and float upward together. |
| Timing | A small change can change the pair or prevent an emission. Test each possibility separately. |

### What the first model supplies

The account and image support the ring layout and opposite dots. Tangency, the exact release endpoints, starting phases, spin direction in tandem, number of turns, pitch, field formula, reset rule and the conversion of time to ticks are modeling choices. They remain open to correction.

The hum remains part of the description. Its use as a timing signal is unconfirmed. The tick counter belongs to the simulation. Leave audio, clicks and any coupling between sound and movement out of v1.

**Priority when sources disagree**  
Use your explicit corrections first, then your own descriptions, then the reference image for spatial context. Treat old code and notes as evidence of what we tried. The image compresses several moments into one picture.

## 02 | What the existing engine actually does

The supplied `codebundle.md` was generated April 3, 2026 at 19:30:51 UTC. It contains 232 file sections, including 202 Rust files. This review targets that snapshot. Confirm the checked-out commit before implementation.

### The useful parts and the gaps

Paths in this table start at `crates/k8dnz-core/src/`.

| Source | Finding and decision |
|---|---|
| `fixed/turn32.rs` and `fixed/math.rs` | Wrapping turns, half-turn and shortest circular distance are already available. Reuse them unchanged. |
| `dynamics/free_orbit.rs` | A advances and C retreats. The alignment check compares their phases to each other. It can succeed anywhere around a ring. Require separate world-space targets. |
| `dynamics/engine.rs` | Entry uses A’s phase as the shared phase. The step and statistics paths duplicate the transition logic. The new path gets one step function and passive observers. |
| `dynamics/lockstep.rs` | Progress saturates. Completion tests only maximum progress. Keep the single angular state, derive height from the integer step count and check the actual final angle. |
| `recipe/defaults.rs` | The default climb advances 1/256 turn for 128 ticks. This is exactly half a turn. It preserves the entry diameter but does not select the correct diameter. |
| `dynamics/reset.rs` | The default reset reuses the exit angles. Freeze the legacy behavior. Make the new restart explicit and independent of color. |

### A concrete counterexample

Recalculating the old default schedule gives its first lock at tick **1,576**. The free phases are `0x94AB7FD0` and `0x94B6D47C`. Their distance is 742,572 units, inside the legacy tolerance of 1,048,576. Neither is at a horizontal endpoint.

At tick **1,704** the legacy path emits at angles `0x14AB7FD0` and `0x94AB7FD0`. They are opposite, but the diameter is tilted. This is the first behavior worth changing in the new model.

**Correction to the earlier description**  
The bundled engine tracks traversal progress. I found no evidence that it resizes the cone with time. The phrase “expanding cone” was a description error. The new model makes fixed geometry explicit and testable.

## 03 | What to reuse and what to set aside

Reuse the small pieces that directly represent the motion or its output. The other experiments can still serve as comparisons.

| Existing area | What the files establish | Action |
|---|---|---|
| `signal/token.rs` | `RgbPairToken` already preserves A then C, with three bytes each. | Reuse the type and its `to_bytes` method. |
| `field/tri_wave.rs` | The private triangle folds a 16-bit ramp before subtracting 32,768. Its actual range is −32,768 through −1. | Keep old streams stable. Test the new color field directly at known coordinates. |
| `signal/rgb_emit.rs` and `cmd/sim.rs` | The simulator offers palette mapping or a shared modulation derived from both readings, with drift and optional alternation. | Read each dot’s color separately from one surface function. |
| `orbexp` | The modular experiment studies equality of phases. The new question has two specific targets. | Retain its arithmetic ideas for tests only. |
| `timeexp` | The bundled generator mixes the tick and seed into a symbol on each tick. Its tests include file-existence checks. | Leave it intact. A future adapter can consume real emission events. |
| ApexTrace, lanes, ARK, Merkle | These examine data representation, packing, fitting or reconstruction. | No imports, target files, fitted parameters or compressed objects in the new path. |

### Why the old size figures stay separate

The README records a 701-byte Genesis probe. Later `NOTES.MD` records a 1,529-byte standalone ARK1 result with 1,407 override bytes. These are different experiments. The bundle’s compact replay function reads a compressed materialization blob, beyond the older note describing an immediate failure. None establishes the new machine’s compression performance.

The Time Experiment replay command reads a target file into an unused symbol variable in this snapshot. Replayed symbols come from ticks. Remove even that input dependency in any future standalone proof. The snapshot also declares the `timeexp` command module without exposing it in the main command enum. A dedicated binary avoids relying on that wiring.

**Boundary for this build**  
No new crate, second repository, dependency, recipe file format, optimizer or compression target. Existing commands and the old recipe version keep their current meanings.

## 04 | Geometry and contact points

Use a right-handed frame. Looking down from above, zero turns points right, a quarter turn points up the plan view, and positive motion is counterclockwise. The centerline is the x-axis in the base plane. At the upper rim it is the parallel diameter at full height.

### A concrete spatial convention

Use one base radius `r` for A, B and C. Place their centers at `(−2r,0)`, `(0,0)` and `(+2r,0)`. The circles are tangent and their interiors do not overlap. Set the upper radius `R = 2r` and height `Z = 5r` for the first model. These proportions are illustrative.

| Dot | Free-orbit release | Same world point on B | World x at transfer |
|---|---|---|---|
| A | A’s right edge, 0 turns | B’s left edge, ½ turn | −r |
| C | C’s left edge, ½ turn | B’s right edge, 0 turns | +r |

**Why the angles change at transfer**  
The center used to measure the angle changes. At A’s right edge, `−2r + r = −r`. At C’s left edge, `2r − r = r`. The new local angles preserve both physical positions. The change of speed and direction is instantaneous in this first model. It makes no claim about forces or smooth velocity through the handoff.

### Surface rule

For completed climb steps `j` out of `N`, the height is `Z × j/N` and the section radius is `r + (R − r) × j/N`. Keep the ratio exact until display. There is no time argument in the radius function. Revisiting a given height always gives the same radius.

In the worked example, `r = 128`, `R = 256`, `Z = 640` and `N = 128`. The section radius is exactly `128 + j` and the height is `5j`. No trigonometry is needed to test these values.

## 05 | Decide exactly when release occurs

Work in unsigned 32-bit turns. For the equations, `Q = 2³²` is a full turn, `H = Q/2` and `U = Q/256`. Store phases as `Turn32`. Use a wider integer for Q itself. Every phase update wraps modulo Q.

### Two simultaneous tests

At the nth free tick use `A(n) = A₀ + n × vA` and `C(n) = C₀ − n × vC` modulo Q. Use the existing shortest circular distance `d`.

**Both conditions must hold on the same tick for release.**

`d(A(n), 0) ≤ ε` and `d(C(n), H) ≤ ε`.

Use `ε = 0` for the reference run. The helper accepts a window smaller than a quarter turn for diagnostic tests. Keep nonzero windows out of the first user-facing recipe. A future tolerance policy must explain what happens to the physical gap at transfer. Do not move a near miss to a contact point silently.

### A small solvable example

Begin on the outer edges with `A₀ = H`, `C₀ = 0`. Give A a step of `5U` and C a step of `7U`, with C’s direction supplied by subtraction. The conditions reduce to `5n ≡ 128` and `7n ≡ 128` modulo 256. Both multipliers are odd, hence invertible modulo 256. Each equation first holds at **n = 128**. A travels 2½ turns and C travels 3½.

At ticks 32 and 96 the two phases agree, respectively at `32U` and `96U`. Neither tick authorizes transfer. At tick zero both dots lie on the diameter but face outward. This is why a line test alone is insufficient under the contact hypothesis.

### Why the old defaults cannot simply be copied

The stored A step is 4,307,890, whose greatest common divisor with Q is 2. From zero, A reaches zero only at multiples of 2³¹ ticks. At those times the odd C step shifts its initial 613,566,756 by either zero or H modulo Q. Neither result is H. Exact simultaneous contact is impossible for those inputs.

With the old tolerance of 1/4096 turn applied separately to the two proposed contact points, the first qualifying sample is tick 3,970,055 by independent enumeration. That is a different experiment. The small example keeps the first run easy to inspect.

## 06 | Specify one tick at a time

Use two active modes, `Free` and `Climb`. Transfer and emission are events. A failed landing terminates the attempt. There is no hidden wait, third orbit or extra tick for transfer, output or reset.

### One call to step

1. **Advance time once.** Tick zero describes the initial state. A request for a step increments a checked `u64` clock. Only angular arithmetic wraps.
2. **If free, advance both dots.** Check the lower gate on the updated phases. A failed test leaves the machine free. A successful test records both pre-transfer angles and initializes `j = 0`, `L = H` on B. End this tick immediately.
3. **If climbing, advance once.** Increment `j` and update `L = L + vL` modulo Q. A has phase L and C always has `L + H`. Both share the same height. There is no separate C integrator.
4. **At j = N, test the actual endpoint.** Accept only `L = 0` or `L = H`. C then occupies the other endpoint. If this fails, return `RimMiss` with the phase and tick, emit zero bytes for the attempt and stop. Never rotate in place to rescue it.
5. **On a valid landing, sample and emit once.** Capture the terminal positions and both RGB readings before resetting. Keep A first even if it is now on the right.
6. **Start the next cycle.** Restore the initial free phases for the next tick. Preserve the global clock, seed and emission count. A one-pair request returns immediately after the emission event.

### Guarantee the intended landing by construction

Set `vL = 3U` counterclockwise and `N = 128` for the example. The turn count is `128 × 3/256 = 1½`. Starting at H, A reaches zero and C reaches H. In general, a turn step that satisfies `N × vL ≡ 0 (mod H)` lands on the required diameter. Use this as an independent test of the loop. Keep the runtime check too.

**No unbounded runs**  
Consume at most the requested tick budget. Process the last permitted tick before deciding whether the request succeeded. Return a distinct limit outcome if the pair count is still short. The limit alone cannot establish that a later alignment is impossible.

## 07 | Make the moving color field observable

Start with a single traveling spectrum on the fixed surface. A pure function takes an angle, height, global tick and seed and returns RGB. Call it at each dot’s position at landing. A viewer can ask for the color at any other point or time without advancing the engine.

### One proposed field, fully specified

Treat the seed `s` as an unsigned 32-bit starting hue in turns. Use the integer definitions from section 5. Let `p` be a surface phase, `j/N` the height fraction and `t` the absolute tick.

```text
height_shift = floor(Q × j / (4 × N))
time_shift   = (t mod 4096) × 5 × (Q / 4096)
hue          = (p + height_shift + time_shift + s) mod Q
brightness   = 128 + floor(127 × j / N)
sector       = floor(6 × hue / Q)
fraction     = (6 × hue) mod Q
up           = floor(brightness × fraction / Q)
down         = brightness − up
```

Write `b` for brightness. Use the row selected by the sector. This produces a sequence of adjoining color ramps, sampled with integer rounding.

| Sector | Red | Green | Blue | Starts at |
|---|---|---|---|---|
| 0 | b | up | 0 | Red |
| 1 | down | b | 0 | Yellow |
| 2 | 0 | b | up | Green |
| 3 | 0 | down | b | Cyan |
| 4 | up | 0 | b | Blue |
| 5 | b | 0 | down | Magenta |

Use widened unsigned arithmetic for products and divisions, with explicit floor rounding. A `u128` intermediate suffices. Construct phases with raw integer units, keep `j ≤ N` and reject `N = 0`. Clock overflow is an error. No platform colorspace conversion, random lookup, π, floating point or wall time enters the calculation.

**Deliberate simplification**  
The quarter-turn shift with height and increase in brightness are candidate interpretations of the moving colors. Only the two landing samples affect output. The path does not accumulate color. Opposite samples in this field are complementary, which limits the variety of pairs. That property belongs to the example formula.

## 08 | A cycle you can check by hand

Use recipe `fixed-v1` with seed zero. Each phase in the table is measured in 256ths of a turn. Radius and height use the coordinates in section 4. At transfer the free and climb rows refer to the same instant.

| Tick | Observation | A | C | Radius | Height | Result |
|---|---|---|---|---|---|---|
| 0 | Initial | 128 | 0 | 128 | 0 | Facing outward |
| 32 | Free | 32 | 32 | 128 | 0 | No transfer |
| 96 | Free | 96 | 96 | 128 | 0 | No transfer |
| 127 | Free | 251 | 135 | 128 | 0 | No transfer |
| 128 | Contact | 0 | 128 | 128 | 0 | Both at B |
| 128 | Enter B | 128 | 0 | 128 | 0 | Climb step 0 |
| 160 | Climb | 224 | 96 | 160 | 160 | Step 32 |
| 192 | Climb | 64 | 192 | 192 | 320 | Step 64 |
| 224 | Climb | 160 | 32 | 224 | 480 | Step 96 |
| 255 | Climb | 253 | 125 | 255 | 635 | No emission |
| 256 | Upper rim | 0 | 128 | 256 | 640 | One pair |

### Byte-level checks

| Pair | Tick | A, then C in RGB hex |
|---|---|---|
| 1 | 256 | `00 A0 FF` · `FF 5F 00` |
| 2 | 512 | `FF 00 C0` · `00 FF 3F` |
| 3 | 768 | `E0 FF 00` · `1F 00 FF` |
| 4 | 1,024 | `00 FF FF` · `FF 00 00` |

The 16-pair binary is 96 bytes long. Compare its SHA-256 against this value.

```text
e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
```

These are calculated reference values for the proposed recipe, independent of a future Rust implementation. The geometry and bytes can be tested separately. A change to the field must leave the geometry trace intact.

## 09 | A small Rust change set

Keep all new behavior under one namespace. A separate CLI binary needs no new workspace member or changes to the old command enum in the supplied layout. Confirm auto-discovery in the actual checkout.

### Production files

Core paths below are relative to `crates/k8dnz-core/src/`.

| Path | Responsibility |
|---|---|
| `lib.rs` | Add only `pub mod vision;`. Keep the legacy exports and engine untouched. |
| `vision/mod.rs` | Export the public recipe, machine and event types. Keep internal helpers private. |
| `vision/recipe.rs` | Define `VisionRecipe::fixed_v1()`, immutable geometry, a name for the model version and validation. The seed is separate. |
| `vision/dynamics.rs` | Own both modes, clock, lower contact, transfer, shared rotation, height, upper test, reset and snapshots. Include the two-endpoint predicate here. |
| `vision/field.rs` | Pure `color_at` using the six ramps. Its inputs describe one surface location. It has no access to dot identity or output history. |
| `vision/emission.rs` | Sample two coordinates at one tick. Return the existing `RgbPairToken`. Keep it a small function with no mutable state. |
| `crates/k8dnz-cli/src/bin/vision.rs` | From repository root. Parse arguments with existing Clap, drive one loop, stream output, report errors. No separate physics or color formulas. |

### Runtime contract

- `VisionMachine::new(recipe, seed)` validates the fixed geometry and parameters. A read-only snapshot exposes the initial state.
- `step()` returns a tick record with its mode, positions and event. Capture the locked state at landing before the internal reset. The caller may observe records without changing the trajectory.
- Model the events as ordinary motion, transfer, successful emission or terminal miss. Represent an absent color as absence, never as black or zero bytes.
- Pass the same record to logging, tests and output. A callback, iterator or simple caller loop is sufficient. Retain only the current state and counters.

Keep the first recipe in Rust. Its name fixes all choices except the seed. The CLI needs no arbitrary recipe parser or flags for individual velocities. Unit tests can construct controlled variants internally. Preserve the old `.k8r` format and all existing hashes.

## 10 | Simulator command and output

The following is the **proposed CLI contract**. These commands become available after the implementation patches. Run them from the repository root.

```bash
cargo run -q -p k8dnz-cli --bin vision -- --pairs 1 --trace
cargo run -q -p k8dnz-cli --bin vision -- --pairs 2 --seed 0
```

| Option | Default and behavior |
|---|---|
| `--pairs` | Positive decimal count, default 1. Stop as soon as the requested count is met. |
| `--seed` | Decimal `u32`, default 0. Changes initial hue only. |
| `--max-ticks` | Positive decimal `u64`, default 65,536. Budget applies to the entire invocation. |
| `--trace` | Write initial, transfer and terminal records plus each intervening step to stderr. Trace is off by default. |
| `--raw` | Write six bytes per completed pair to stdout. The default is one human-readable line per pair. |

### Expected first line

```text
pair=1 tick=256 a=00A0FF c=FF5F00
```

Use uppercase two-digit hex per RGB byte, A followed by C. Send the model identifier, seed, total ticks, transfers, emissions and final status to stderr. Do not include filenames, local times or timing benchmarks in deterministic output.

### Trace details

Use stable integer fields for tick, cycle, stage, A phase, C phase, climb step, total climb steps and event. Print raw unsigned turn units. On transfer include the two free phases and the two B phases in a **single** tick record. On emission include both RGB values and both terminal phases. Use fixed geometry plus `j/N` to reconstruct the view. A complete one-pair trace has 257 state records including tick zero, excluding the summary.

### Exit behavior

Exit 0 only for the exact requested count. Use 2 for argument or validation errors, 3 for budget exhaustion, 4 for a terminal rim miss and 1 for I/O or internal failure. Reject invalid inputs before writing output. Check flush errors. A failed multi-pair stream may contain complete earlier pairs. Treat all output from a failing invocation as incomplete. Never invent a missing pair or silently return success after a short run.

## 11 | Implementation sequence

### Patch 0 · Protect the old work

Review the current branch and tracked changes. Record the commit and toolchain. Capture the existing workspace test results before editing. Use a separate worktree for the proposed branch to leave the local working directory alone. The new worktree starts at the committed HEAD. It excludes any uncommitted or untracked files.

```bash
git status --short --branch
git rev-parse HEAD
git worktree list
rustc --version
cargo --version
git worktree add -b vision/fixed-frustum-v1 ../K8DNZ-vision HEAD && cd ../K8DNZ-vision
cargo metadata --no-deps --format-version 1
unset UPDATE_GOLDENS
cargo test -p k8dnz-core --test cadence_ticks_stable --test golden_stream
```

Check for an existing branch or worktree first. Reuse an existing matching worktree if present. Never force a checkout or discard edits. Record any baseline failure before changing code. The file-dependent tests may need a local `text/Genesis1.txt` fixture. Keep the vision tests independent of it.

### Patch 1 · Get the motion right

Add the module export, recipe and dynamics. Internally separate the motion step from its eventual color readout. Write the two false-alignment tests, the positive transfer, and the exact landing test first. Implement a single cycle through a terminal landing record.

**Stop here for the first inspection.** A test should show ticks 0, 32, 96, 128, 192 and 256 with the positions from section 8. Perturb one velocity and prove a pair cannot be authorized at a tilted rim diameter. No color work is needed to make this decision.

### Patch 2 · Add the surface and pair

Implement the pure field and emission functions, connect them to valid landings, then add the reset. Prove that the first two pairs differ and that the global clock survives reset. Verify the bytes independently of the trace text.

### Patch 3 · Make it inspectable

Add the binary and focused integration tests. Verify seed zero, nonzero seed, exact budget, short budget, trace equivalence, clean-directory operation and the 16-pair checksum. Document the commands in `docs/vision-v1.md`. This completes the minimal Rust build.

### Patch 4 · Review visually

Use a read-only view of a captured trace. Compare it with the remembered motion and revise only the smallest assumption that fails. Leave compression and parameter tuning outside this patch.

## 12 | Tests that can disprove the model

Put private helper tests beside the Rust functions. Use `crates/k8dnz-core/tests/vision_cycle.rs` for the public trajectory and `crates/k8dnz-cli/tests/vision_cli.rs` for process behavior. Assertions must check positions, events and bytes.

| Test | Specific failure it must catch |
|---|---|
| Geometry remains fixed | Compare geometry at start, transfer, every climb tick and reset. Verify both endpoint radii and the same radius on repeat visits to a height. |
| Free direction and speed | First phases are `133U` and `249U`. Verify the constant signed modular changes on every free tick, including wraps. |
| Wrong point or time | Reject the outward start, equal phases at ticks 32 and 96, and contacts on adjacent ticks. Confirm exact simultaneous release at 128. |
| Circular tolerance | For a diagnostic window of 1 raw unit, accept `Q−1` near zero and `H+1` near H together. Reject either distance 2. Zero tolerance accepts only exact hits. |
| Handoff and climb | Compare physical contact points before and after transfer. Assert no climb step at the transfer tick, identical heights and exact half-turn separation for all 129 climb states. |
| Early or false landing | At 255 no pair exists. With `vL = 3U + 1` raw unit, the final A phase is 128 raw units past zero. Require a terminal miss with no output. |
| Shift both starts one tick | Use `A₀ = H + 5U`, `C₀ = 0 − 7U` modulo Q. Release at 127 and emit at 255. Expect `00A2FF` and `FF5D00`. |
| Shift only A | Keep C at zero. A needs tick 127 modulo 256 and C needs 128. Observe a complete 256-tick period with no transfer. |
| Field and identity | Check the six sectors, wrap, brightness endpoints, height and time dependence. Change seed by H to swap the example colors while leaving times unchanged. |
| Determinism and reset | Check 17 cycles, verify pair 17 equals pair 1. Compare debug and release builds. Verify trace on and off yields the same raw stream. |
| Malformed or partial runs | Reject zero speeds, equal free speeds, zero climb duration, invalid geometry and bad arguments. Test last-tick success, short budget, checked clock overflow and write failure. |

On a 16-position circle, enumerate every starting pair and all ordered, unequal step sizes 1–7. Scale positions and steps by Q/16. Compare the first contact over ticks 1–16 with the direct modular equations. Independent enumeration gives **624 hits and 10,128 misses across 10,752 cases**. Assert each tick or miss individually.

## 13 | Verification in a clean directory

Run the following after the new files exist. These are Bash commands for the Mac development workflow. They use a fresh temporary directory and leave the original files untouched.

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
test "$(shasum -a 256 a.bin | cut -d ' ' -f 1)" = "$expected"
code=0
(cd opt && ./vision --pairs 1 --max-ticks 255 --raw) > short.bin || code=$?
test "$code" -eq 3
test ! -s short.bin
(cd opt && ./vision --pairs 1 --max-ticks 256 --raw) > one.bin
test "$(wc -c < one.bin)" -eq 6
cmp one.bin <(head -c 6 a.bin)
printf 'Verified in %s\n' "$proof_dir"
)
```

These commands assume the usual host layout. If Cargo relocates the binaries, use the target directory reported by `cargo metadata`. Each binary runs in a separate folder with no data files. The comparison happens outside both folders.

### Before merging

Run `cargo test --workspace` with the usual fixtures, compare against baseline failures and inspect `git diff --stat` plus `git status --short`. Check formatting on changed files. Keep old golden values intact. Record command results, model version, seed, commit and checksum.

The legacy checks expect 993,399 ticks for 256 pairs and 16,335,504 ticks for 4,201 pairs. Those values belong to the old engine only.

## 14 | Review the motion before adding complexity

A short read-only viewer is the best way to catch a mathematically consistent misunderstanding of the account. Begin with still frames from the approved trace. Add playback only when the still frames make sense.

### What to show

| Frame | What to inspect |
|---|---|
| 0, 32 and 96 | Use a top view for the individual orbits. The dots travel in opposite directions. A matching angular phase away from the contact points does nothing. |
| 127 and 128 | Freeze immediately before and at release. Show the same two dots touching B with no position jump. A diagnostic overlay may identify their original circles. |
| 160, 192 and 224 | Use an oblique view. Show the two points going around the same stationary surface, always opposite, with the color bands moving underneath. |
| 255 and 256 | Check that both dots arrive on the upper diameter together. Stop their angular motion and show the exact two sampled colors. |
| After 256 | In single-cycle playback, lift the pair straight upward with horizontal positions and captured RGB values held fixed. End the shot. |

### Representation rules

- Default to a black background, a stationary camera and a fixed mesh. Omit labels and the inferred centerline in the normal view. Allow a separate diagnostic view with labels, axes and tick numbers.
- Draw only two active dots. The reference image depicts both starting and finishing positions. Avoid suggesting that four dots are active simultaneously.
- Use the captured trajectory. For wall shading, export a sampled grid from the same Rust field function at selected ticks. A renderer has no authority over the alignment, clock or emitted colors.
- Render-only floating-point projection may use a configurable turn-to-angle scale. Keep π and trigonometry outside the engine. The optional rise and any visual hold consume zero simulation ticks.

### Questions for visual review

1. Which positions on A and C best match the instant they came free?
2. Which direction and how many turns best match the shared climb?
3. Did the color stay on the wall until landing, or did each dot visibly gather color on the way up?
4. What was visible after the pair floated away?

Record each answer as a correction, a confirmed detail or an open question. Preserve uncertainty when the original memory does not settle it. A replay demonstrates the chosen interpretation.

## 15 | Completion and the next experiment

### Accept the reconstruction when

- The first cycle follows the reference geometry, all contact and miss controls pass, and the fixed mesh stays unchanged at every tick.
- Seed and clock reproduce the expected bytes in an empty directory. The new simulator has no target input or implicit file lookup.
- The original simulator and its existing reference streams are preserved. Every intentionally revised assumption is documented with its test consequences.
- A visual comparison records the points of agreement and any remaining discrepancies. Keep numerical verification distinct from personal confirmation.

### The limit we can already predict

The reference cycle lasts 256 ticks. The moving field advances `5/16` of a turn between landings. Since 5 and 16 are coprime, the phase recurs after 16 cycles. The example produces **16 distinct pairs** and then repeats. Each dot’s channels complement the other’s at the rim.

This makes a useful calibration sequence. It also rules out treating the six output bytes as six independent bytes of information. A one-tick shift can change a pair, but this smooth field cannot guarantee a dramatic change on every tick. No compression ratio follows from this build.

### First research question after visual review

Measure how many genuinely different pairs the confirmed mechanism can produce, and at what times. Change one supported assumption at a time. If the observed field needs richer movement, compare the single traveling wave with one additional wave. Compare their periods, repeated pairs and timing sensitivity before discussing data fitting.

If the Sequential Rim Timemap experiment resumes, index actual emissions separately from clock ticks. Keep empty ticks empty. Count every recipe, seed, index, correction and header byte. Decode in a fresh directory with the original file absent and verify exact byte equality outside the decoder. A short stored schedule alone cannot establish compression.

### Evidence and scope

The review used `VISUAL.jpeg`, `NOTES.MD`, `NOTES2.MD`, `TODO2.MD`, `BLUEPRINT.MD`, `README.md` and `codebundle.md`. The personal accounts are dated November 18, 2023 and February 10, 2026. The fixed-shape clarification takes precedence over all earlier wording.

Independent integer calculations checked the old timing counts and the proposed test vectors. No Rust build, repository change or branch creation was performed for this plan.

**Start with Patch 0 and Patch 1.** Get the two false alignments, the exact handoff and the upper-centerline landing right before adding color or compression.
