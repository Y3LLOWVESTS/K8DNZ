cd /Users/mymac/Desktop/K8DNZ
mkdir -p docs

(
set -o noclobber
cat > docs/vision-math-v1.md <<'EOF'
# K8DNZ — Fixed Frustum Mathematical Reference

Version: 1.0
Established: December 12, 2026
Status: Computationally verified reference model
Milestones: P1–P3, M1–M6a

## 1. Purpose

This document establishes the mathematical foundation of the
reconstructed Cadence mechanism.

The objective is to describe a deterministic geometric system
whose motion, alignment, color sampling, emissions, inverse
operations and representational capacity can be independently
calculated and verified.

The reference model must remain stable while future research
investigates alternative interpretations of the original vision.

This document does not establish general-purpose compression,
physical validation or complete visual fidelity.

## 2. Original mechanism

The reconstruction preserves the following characteristics:

- Circles A, B and C have identical circumferences.
- Circle B forms the lower rim of a fixed frustum.
- The frustum remains stationary.
- Dot A and dot C orbit independently at unequal steady speeds.
- Their free-orbit directions are opposite.
- Simultaneous lower centerline contact authorizes transfer.
- Both dots spiral upward in perfect tandem.
- The dots remain on opposite sides of the frustum.
- The frustum surface has an evolving color field.
- Successful upper centerline arrival authorizes emission.
- Each dot takes its local surface color.
- Emission preserves the identities and order of the dots.
- Incorrect timing may change the emitted pair or prevent emission.

The original account also includes a black surrounding space,
a steady high-pitched hum and upward departure after landing.

The computational significance of the hum remains unknown.
Audio and post-emission departure are not simulated in v1.

## 3. Provisional mathematical assumptions

The following are implementation choices, not established
properties of the original vision:

- Tangent placement of the three lower circles.
- Exact lower contact coordinates.
- Discrete integer time.
- Unsigned 32-bit angular resolution.
- Selected initial phases and angular velocities.
- Linear vertical progression.
- The selected frustum dimensions.
- Counterclockwise lockstep rotation.
- A single traveling hue field.
- The selected height-dependent brightness function.
- Complementary antipodal colors.
- A seed controlling the initial hue.
- Deterministic reset to the initial free-orbit phases.
- A globally continuing clock.

These assumptions may be investigated through separately
versioned models.

The fixed-v1 reference must not be silently redefined.

## 4. Mathematical notation

Q = 2^32 = 4294967296

H = Q / 2

U = Q / 256

Q represents one complete turn.
H represents half a turn.

All angular operations are performed modulo Q.

Time is an unsigned integer tick counter.

Angular arithmetic wraps. Clock arithmetic is checked.

The core mechanism requires neither floating-point arithmetic
nor pi.

Trigonometry and configurable pi/tau are reserved exclusively
for optional visualization.

## 5. Fixed geometry

Reference dimensions:

- Lower radius r = 128
- Upper radius R = 256
- Frustum height Z = 640

Ring centers:

- A = (-2r, 0)
- B = (0, 0)
- C = (+2r, 0)

All three lower circles have radius r.

At climb step j of N:

radius(j) = r + (R - r) * j / N

height(j) = Z * j / N

The geometry has no time-dependent scaling.

For the reference climb duration N = 128:

radius(j) = 128 + j

height(j) = 5j

The dot positions change.
The geometry itself does not.

## 6. Free-orbit dynamics

Let:

a0 = initial A phase
c0 = initial C phase
va = A angular step
vc = C angular step

At local free-orbit tick n:

A(n) = (a0 + n * va) mod Q

C(n) = (c0 - n * vc) mod Q

Reference parameters:

a0 = H
c0 = 0
va = 5U
vc = 7U

Both dots advance independently.

Dot A rotates counterclockwise.
Dot C rotates clockwise.

## 7. Exact lower alignment

Transfer requires both conditions on the same tick:

A(n) = 0

C(n) = H

The corresponding modular equations are:

va * n = -a0 mod Q

vc * n = c0 - H mod Q

For an individual equation:

v * n = b mod Q

A solution exists if and only if gcd(v, Q) divides b.

After division by that greatest common divisor, modular
inversion produces the solution residue and period.

The two contact equations must then have compatible residues.

For the reference parameters:

5n = 128 mod 256

7n = 128 mod 256

The smallest positive simultaneous solution is:

n = 128

Equal local phases at ticks 32 and 96 do not authorize
transfer because the dots are not at their respective
physical contact points.

This distinguishes exact geometric alignment from simple
equality of angular phase.

## 8. Positional continuity at transfer

At transfer:

- A has local phase zero.
- C has local phase H.

Measured relative to B:

- A acquires local phase H.
- C acquires local phase zero.

Their world positions are unchanged:

A_world_x = -r

C_world_x = +r

The coordinate origins change, not the physical positions.

Transfer does not consume an additional tick.

The model preserves position but does not simulate forces
or continuous acceleration through the transfer.

## 9. Lockstep dynamics

The two dots share one angular state L.

At climb step j:

L(j) = (H + j * vl) mod Q

A_climb(j) = L(j)

C_climb(j) = (L(j) + H) mod Q

Reference parameters:

vl = 3U
N = 128

Both dots have identical angular progression and height.

Their angular separation is always H.

The reference climb travels:

N * vl / Q = 3 / 2 turns

At the final step:

A_climb(N) = 0

C_climb(N) = H

The upper diameter condition is:

N * vl = 0 mod H

Failure of the upper diameter condition produces a terminal
rim miss and no color pair.

## 10. Reference timing

The reference free-orbit duration is 128 ticks.

The reference climb duration is 128 ticks.

Therefore:

T = 256 ticks per successful emission cycle.

The global clock continues across resets.

For an emitting fixed-reset recipe, the one-based emission
index i has absolute tick:

t(i) = i * T

The iterative state machine and closed-form evaluator must
produce identical events, positions and output bytes.

The closed-form evaluator does not need to simulate preceding
cycles.

## 11. Deterministic color field

Inputs:

- Surface phase p
- Climb step j
- Total climb steps N
- Absolute tick t
- Unsigned 32-bit seed s

Field equations:

height_shift = floor(Q * j / (4 * N))

time_shift = (t mod 4096) * 5 * (Q / 4096)

hue = (p + height_shift + time_shift + s) mod Q

brightness = 128 + floor(127 * j / N)

sector = floor(6 * hue / Q)

fraction = (6 * hue) mod Q

up = floor(brightness * fraction / Q)

down = brightness - up

Let b denote brightness.

RGB sector definitions:

| Sector | Red  | Green | Blue |
|--------|------|-------|------|
| 0      | b    | up    | 0    |
| 1      | down | b     | 0    |
| 2      | 0    | b     | up   |
| 3      | 0    | down  | b    |
| 4      | up   | 0     | b    |
| 5      | b    | 0     | down |

The field is a deterministic, quantized traveling spectrum.

Each dot samples the same surface function independently.

The climb trajectory does not accumulate color or retain
previous samples.

Only the two authorized landing samples form the emission.

## 12. Ordered emission

Each successful emission contains six bytes:

A.red
A.green
A.blue
C.red
C.green
C.blue

Dot identity is preserved.

At seed zero, the first four reference emissions are:

| Index | Tick | A RGB  | C RGB  |
|-------|------|--------|--------|
| 1     | 256  | 00A0FF | FF5F00 |
| 2     | 512  | FF00C0 | 00FF3F |
| 3     | 768  | E0FF00 | 1F00FF |
| 4     | 1024 | 00FFFF | FF0000 |

The first sixteen emissions occupy 96 bytes.

Reference SHA-256:

e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6

## 13. Field periodicity

The absolute-time hue field has a period of 4096 ticks.

For an emitting recipe with cycle duration T:

P = 4096 / gcd(4096, T)

P is the sampled hue period in emissions.

Reference fixed-v1:

T = 256
P = 16

Diagnostic shifted-v1:

T = 255
P = 4096

The shifted recipe advances both initial free-orbit positions
by one free-orbit tick.

It therefore reaches lower contact one tick earlier without
changing the frustum geometry or climb duration.

For P >= 2, shifting the emission index by P / 2 swaps
the two complementary colors.

An individual repeated RGB pair does not necessarily imply
that the entire emission sequence has completed its period.

## 14. Upper-rim alphabet

At the upper rim:

brightness = 255

The six-sector spectrum has:

K = 6 * 255 = 1530

distinct quantized hue ranks.

The hue rank is:

k = floor(K * hue / Q)

where:

0 <= k < 1530

Each rank identifies one ordered RGB pair.

The two colors are complementary under the v1 field.

Consequently, the nominal six-byte emission does not contain
48 independent bits of information.

The maximum information capacity of a single pair across
the seed domain is:

log2(1530) = approximately 10.58 bits

An exact fixed-width selector requires 11 bits.

## 15. Individual inverse mathematics

For a valid hue rank k, its exact integer hue interval is:

lower(k) = ceil(k * Q / K)

upper(k) = ceil((k + 1) * Q / K)

The interval is half-open:

[lower(k), upper(k))

The interval contains either:

2807168 or 2807169

integer hue values.

For a known emission index, the non-seed contribution to hue
can be calculated directly.

Subtracting this contribution modulo Q produces the exact
set of seeds that generate the target pair at that index.

This set can wrap around zero.

For a known seed, modular inversion determines which
emission indices within a sampled period produce the target.

No exhaustive scan of the full seed domain is required.

## 16. Joint seed inversion

For multiple target constraints:

(index_1, pair_1)
(index_2, pair_2)
...
(index_m, pair_m)

Each constraint identifies an exact modular seed interval.

The common seed set is:

S = S1 intersect S2 intersect ... intersect Sm

An empty intersection proves that the selected target
sequence is unreachable under the shared-seed model.

A nonempty intersection identifies all compatible seeds.

Each valid witness seed must reproduce every constraint.

This is an exact reachability calculation, not a heuristic
seed search.

For fixed-v1, seed 42 produces a complete native period
shared by 350897 seeds:

[0, 350897)

The original numerical seed is therefore not uniquely
recoverable from that emission period.

## 17. Exact sequence capacity theorem

Let:

K = 1530
P = sampled hue period
m = number of consecutive emissions

For a nonempty prefix:

B(m, P) = K * min(m, max(1, P / 2))

For an empty prefix:

B(0, P) = 1

Here P belongs to the supported power-of-two sampled periods,
from 1 through 4096.

For arbitrary selected emission indices, the number of
distinguishable sequences is K multiplied by the number of
distinct index residue classes modulo max(1, P / 2).

### Boundary proof

The hue-rank boundaries are:

b_k = ceil(k * Q / K)

Each observed emission translates this boundary set within
the circular seed domain.

Half-turn translations preserve the boundary set because K
is even.

Let g = Q / P.

All differences between sampled hue offsets are multiples
of g.

If two translated boundaries coincide, then the corresponding
unrounded boundary difference differs from the sampled hue
offset difference by less than one integer phase unit.

After multiplication by K, this difference is a multiple
of g whose magnitude is less than K.

Since g >= 1048576 > K, that difference must be zero.

Because gcd(K, Q) = 2, the only possible coincident
translation classes are zero and half a turn.

Distinct classes therefore contribute exactly K boundaries
each.

Each rank constraint describes a circular interval shorter
than a half-turn. A nonempty intersection of these intervals
is connected on the circular domain.

Thus separated boundary cells cannot represent the same
ordered observation vector.

Counting the distinct boundary cells gives B(m, P).

### Reference capacities

| Observations | Fixed-v1 | Shifted-v1 |
|--------------|----------|------------|
| 0            | 1        | 1          |
| 1            | 1530     | 1530       |
| 2            | 3060     | 3060       |
| 4            | 6120     | 6120       |
| 8            | 12240    | 12240      |
| 16           | 12240    | 24480      |
| 2048         | 12240    | 3133440    |
| Full period  | 12240    | 3133440    |

The full fixed-v1 sequence family requires 14 selector bits.

The full shifted-v1 sequence family requires 22 selector bits.

These values represent exact family selection costs before
serialization overhead.

They do not represent arbitrary-data compression ratios.

## 18. Canonical sequence representation

Multiple seeds can produce identical observation vectors.

The sequence index assigns a canonical selector to each
distinct circular seed cell.

Ranking maps a seed or reachable sequence to its selector.

Unranking maps the selector to a canonical representative
seed.

This process eliminates redundant seed representations.

The index counts translated boundary sets mathematically,
rather than retaining every boundary in memory.

The largest supported index uses 2048 translated base
values, requiring 8192 logical bytes of boundary storage.

The fixed-v1 full-family index requires only eight base
values, or 32 logical bytes.

All 12240 reference selectors have been tested.

An independent shifted-recipe boundary oracle enumerated
3133440 distinct boundaries.

## 19. Native sequence descriptor

Format identifier:

K8S1

Layout:

| Component       | Size                    |
|-----------------|-------------------------|
| Format magic    | 4 bytes                 |
| Recipe ID       | 1 byte                  |
| RGB pair count  | 8 bytes, little-endian  |
| Selector        | ceil(selector_bits / 8) |

Recipe IDs:

0 = fixed-v1
1 = shifted-v1

The selector uses little-endian storage.

Unused selector padding bits must be zero.

An empty sequence contains no selector bytes.

The decoder reconstructs the canonical seed and generates
the requested number of native RGB pairs.

The complete saturated reference descriptor occupies 15 bytes.

The complete saturated shifted descriptor occupies 16 bytes.

Both formats require the shared versioned mathematical model.

They contain no hidden target corpus, retained RGB stream,
explicit seed, residual or checksum.

## 20. Arbitrary binary timing descriptor

Format identifier:

K8T1

The shifted recipe and seed zero provide the reference timing
alphabet.

Byte values 0 through 255 map to corresponding hue ranks.

For each byte, the encoder selects its earliest matching
emission within the sampled period.

The stored address is zero-based and occupies 12 bits.

Addresses are independently selected.

This is random-access representation, not a requirement
that the selected emissions occur consecutively.

Descriptor size for m source bytes:

12 + ceil(12 * m / 8)

Layout:

- Four-byte format magic.
- Eight-byte little-endian source length.
- Packed 12-bit emission addresses.

An odd final address requires four zero padding bits.

All 65536 two-byte inputs have been round-trip verified.

The direct-byte rank mapping was also tested against
consecutive shared-seed emissions.

Across the fixed and shifted reference recipes:

131072 two-byte reachability cases tested.
Zero reachable cases.

This is a limitation of the current mapping and field,
not a theorem about all possible Cadence fields.

The timing descriptor provides exact arbitrary-byte
representation but expands the source.

## 21. Standalone reconstruction

The vision_repr CLI supports:

- encode-timing
- encode-sequence
- decode
- inspect

The decoder requires a supported descriptor and the shared
model implementation.

It does not require the original source file.

The decoder enforces a caller-supplied maximum output size.

Standalone reconstruction has been verified from separate
temporary directories using independent encoder and decoder
invocations.

Debug and release builds produced identical descriptors.

This verifies source-file independence within the tested
environment. It is not a claim of formal process isolation
or cross-architecture verification.

## 22. Verification record

Final workspace regression:

352 passed
0 failed
1 intentionally ignored benchmark

Targeted release verification:

95 vision core tests
8 vision cycle integration tests
2 vision binary tests
9 vision CLI integration tests

Total: 114 passed

Explicit release benchmark:

1 passed
0 failed

The benchmark is intentionally excluded from ordinary
workspace test runs.

A documentation formatting error in sequence.rs initially
caused rustdoc to interpret a mathematical expression as
Rust source.

The expression was converted to inline code formatting.

The subsequent complete workspace regression passed.

No algorithm changes were necessary.

## 23. Benchmark environment

Hardware:

Intel Core i5-8257U at 1.40 GHz
8 GiB system memory
x86_64 macOS

Toolchain:

rustc 1.96.1
cargo 1.96.1

Benchmark seed:

305419896

Five measured repetitions per operation after warmup.

Reported times are medians.

## 24. Benchmark results

| Operation | Fixed-v1 | Shifted-v1 |
|-----------|----------|------------|
| Iterative generation, 10000 pairs | 41.256 ms | 41.187 ms |
| Closed-form generation, 10000 pairs | 0.582 ms | 0.583 ms |
| Generation speedup | 70.922x | 70.606x |
| Inverse scan, 128 targets | 117.620 us | 28.891 ms |
| Modular inverse, 128 targets | 12.350 us | 28.627 us |
| Inverse speedup | 9.523x | 1009.236x |
| Joint grid speedup | 21.274x | 14.603x |
| Distant query cost | 60 ns | 60 ns |

Generation outputs matched exactly.

All inverse queries matched the exhaustive period scans.

Joint seed reports matched independent forward evaluations
on the 4100-candidate test grids.

The complete seed-domain counts follow from the exact
interval mathematics, not exhaustive 32-bit enumeration.

The fixed and shifted joint tests found respectively
350896 and 475628 compatible seeds for their specific
benchmark constraints.

These are different test conditions from the seed-42
reference example.

### Sequence index measurements

| Metric | Fixed-v1 | Shifted-v1 |
|--------|----------|------------|
| Selectors | 12240 | 3133440 |
| Selector bits | 14 | 22 |
| Construction | 1.354 us | 277.470 us |
| Rank per operation | 67 ns | 6.320 us |
| Unrank per operation | 693 ns | 206.386 us |
| Logical base storage | 32 B | 8192 B |
| Inline index size | 96 B | 96 B |

Logical storage excludes allocator overhead and any
additional allocation capacity.

### Process memory

Maximum resident set size: 2244608 bytes

Peak memory footprint: 1622016 bytes

Benchmark runtime: 1.08 seconds

These memory figures describe the benchmark process,
not an isolated measurement of the sequence index.

All performance measurements are specific to the tested
workloads, implementations and hardware.

## 25. Exact descriptor measurements

| Representation | Source | Descriptor |
|----------------|--------|------------|
| Native fixed-v1 RGB | 24576 B | 15 B |
| Native shifted-v1 RGB | 24576 B | 16 B |
| Arbitrary binary timing | 4096 B | 6156 B |

All three decoded exactly.

All descriptor bits were accounted for.

The native sequence descriptors describe members of small
mathematically constrained generator families.

The arbitrary binary descriptor does not compress.

The native results must not be presented as arbitrary-file
compression results.

## 26. Source organization

Core mechanism:

crates/k8dnz-core/src/vision/

Mathematical modules:

- math/alignment.rs
- math/closed_form.rs
- math/period.rs
- math/inverse.rs
- math/capacity.rs
- math/representation.rs
- math/sequence.rs
- math/descriptor.rs

Executables:

crates/k8dnz-cli/src/bin/vision.rs

crates/k8dnz-cli/src/bin/vision_repr.rs

Verification:

crates/k8dnz-core/tests/vision_cycle.rs

crates/k8dnz-core/tests/vision_bench.rs

crates/k8dnz-cli/tests/vision_cli.rs

The original legacy engine and experiments remain separate.

## 27. Reproduction commands

Workspace regression:

    cargo test --workspace

Targeted mathematical regression:

    cargo test -p k8dnz-core --lib vision

Explicit release benchmark:

    cargo test --release -p k8dnz-core --test vision_bench -- --ignored --nocapture --test-threads=1

Reference emission stream:

    cargo run -q -p k8dnz-cli --bin vision -- --pairs 16 --seed 0 --raw > /tmp/vision-reference.bin

Reference checksum:

    shasum -a 256 /tmp/vision-reference.bin

Standalone descriptor CLI:

    cargo run -q -p k8dnz-cli --bin vision_repr -- --help

## 28. Evidence locations

M5d standalone proof:

/tmp/k8dnz-m5d.yP8MrD

M6a initial workspace and environment:

/tmp/k8dnz-m6.5pKWy6

M6a successful release benchmark:

/tmp/k8dnz-m6-bench.VHFdwt

M6a.1 corrected workspace verification:

/tmp/k8dnz-m6-final.FpTE4I

Temporary directories should not be relied upon for permanent
retention. Preserve the relevant logs outside temporary
storage when practical.

## 29. Established conclusions

The reconstructed model provides:

- Exact simultaneous lower contact mathematics.
- Fixed geometric cross-sections.
- Position-preserving transfer.
- Exact half-turn lockstep separation.
- Deterministic upper-rim emission.
- Closed-form random access.
- Exact sampled periodicity.
- Exact individual inverse operations.
- Exact joint seed reachability.
- Exact sequence-family cardinality.
- Canonical rank and unrank operations.
- Standalone native sequence reconstruction.
- Reversible arbitrary-byte timing representation.
- Complete descriptor bit accounting.
- Successful workspace and release regressions.

## 30. Outstanding limitations

The current field has one scalar hue degree of freedom.

Its antipodal samples are complementary.

Its sampled time evolution is periodic.

Its geometry, reset rule, brightness profile and hue law
remain provisional interpretations.

A larger nominal RGB alphabet does not by itself establish
greater useful information capacity.

The arbitrary timing representation expands data.

The descriptors do not provide corruption detection through
a checksum or cryptographic authentication.

Cross-architecture determinism has not yet been empirically
established.

Visual fidelity review remains deferred.

No claim has been established that this model compresses
arbitrary files or achieves the historical Genesis target.

## 31. Reference preservation policy

Future research must preserve:

- Existing fixed-v1 output bytes.
- Existing fixed-v1 timing.
- Existing mathematical invariants.
- Existing descriptor interpretation.
- Existing golden-stream tests.
- Existing legacy codec behavior.

New field families should have independent model identities.

Any new parameters must have explicit information costs.

Any claimed capacity increase must be independently verified.

No target-derived tables or corpus knowledge may be hidden
inside a supposedly general decoder.

## 32. Next research direction

Investigate the expressiveness of the evolving frustum
color field while preserving the verified motion.

Questions:

1. Must opposite colors be complementary?
2. Can additional deterministic wave components remove
   unnecessary antipodal color dependencies?
3. Can the sampled period increase without compromising
   mathematical invertibility?
4. Can distinct local color samples provide substantially
   more independent information?
5. Can larger sequence families retain compact mathematical
   descriptions and efficient inverse operations?
6. Which changes are faithful to the original vision, and
   which are merely additional mathematical hypotheses?

Evaluate these questions before resuming optimization of
compression, ARK, ApexTrace or timemap experiments.

The next objective is understanding the field, not forcing
a particular compression result.

EOF
)