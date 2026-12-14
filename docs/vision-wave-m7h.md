# K8DNZ / Cadence Algorithm

## Consolidated Wave-Field Mathematical Specification

Version: M7h-v1
Date: 2026-12-13
Status: M7g implementation and regression verified
Language: Rust
Scope: Fixed-frustum reconstruction and mathematical field research

## 1. Purpose

This specification consolidates the deterministic mathematical
foundation developed through M7g.

It describes the reconstructed mechanism, field families, exact
information capacities, sequence indexing, inverse mathematics,
verification evidence, and boundaries of the current research.

It does not establish independent-file compression performance.

The original reference implementation remains unchanged in behavior.
Experimental fields coexist with it.

## 2. Original vision and modeling assumptions

The original account establishes:

- Three circles A, B and C with identical circumferences.
- A and C traveling in opposite directions at unequal steady speeds.
- Simultaneous alignment along an inferred horizontal centerline.
- One stationary truncated cone whose lower rim is circle B.
- Two dots spiraling upward in perfect tandem on opposite sides.
- An orderly, continuously changing surface color field.
- Simultaneous upper-centerline arrival and ordered color emission.
- Sensitivity to incorrect timing.
- A black surrounding environment and a steady high-pitched hum.

The function of the hum remains unknown.

The following are engineering choices rather than established
properties of the original account:

- Tangent base-circle placement.
- Numerical geometry and velocity constants.
- Discrete tick representation.
- Exact inward-contact and upper-diameter predicates.
- Shared angular velocity and climb duration.
- Deterministic cycle reset.
- Hue and RGB equations.
- Seed decomposition.
- Temporal wave frequencies and symmetry-breaking pulse.

These choices remain independently revisable and versioned.

## 3. Arithmetic conventions

Q = 2^32 = 4294967296
H = Q/2 = 2147483648
U = Q/256 = 16777216
L = 2^16 = 65536
K = 1530

Angles use unsigned 32-bit fixed-point turns.

All angular wrapping uses modular arithmetic.

The absolute tick is a checked unsigned 64-bit integer.

Core calculations contain no floating-point arithmetic,
trigonometry, pi, wall-clock dependence, or hidden randomness.

Signed spatial displacement uses widened integer intermediates
and division truncated toward zero.

Quantizer boundaries use explicit floor or ceiling division
as specified.

Pi and tau may be used exclusively in optional visualization.

## 4. Mechanical model

Reference geometry:

- Radius of A, B and C: 128.
- Upper frustum radius: 256.
- Frustum height: 640.
- Circle centers: (-256,0), (0,0), (+256,0).

At climb step j out of N:

radius = 128 + 128*j/N
height = 640*j/N

These are exact geometric ratios.

Neither radius nor height depends on absolute time independently
of the climb coordinate.

For fixed-v1:

A_initial = H
C_initial = 0
A_velocity = 5U
C_velocity = 7U
Lockstep_velocity = 3U
N = 128

At free tick n:

A(n) = (A_initial + n*5U) mod Q
C(n) = (C_initial - n*7U) mod Q

Transfer requires both conditions on the same tick:

A(n) = 0
C(n) = H

Equal local phases at ticks 32 and 96 do not authorize transfer.

The first valid transfer occurs at tick 128.

At transfer, local frustum phases become H and 0, preserving
both physical contact positions.

During climb:

A(j) = (H + j*3U) mod Q
C(j) = (A(j) + H) mod Q

At j = 128:

A = 0
C = H

The first valid emission occurs at absolute tick 256.

A terminal landing away from the upper diameter is rejected.
A failed lower contact does not trigger transfer.
No intermediate climb sample is an emitted pair.

The shifted-v1 recipe advances both initial free phases
by one free-orbit step.

Its first transfer is at tick 127.
Its first emission is at tick 255.

Both recipes restore their own initial free phases after emission,
while preserving the global clock.

## 5. Exact contact and direct access

For arbitrary supported exact-contact parameters, solve the
individual modular linear congruences for the two inward targets.

A simultaneous solution exists only when the individual
solutions are compatible under their modular periods.

Use greatest common divisors and modular congruence composition.

No simulation across every intervening tick is necessary.

For the two calibrated emitting recipes, define T as the cycle
duration:

fixed-v1: T = 256
shifted-v1: T = 255

For one-based emission index n:

tick(n) = T*n

The multiplication must fit the unsigned 64-bit clock domain.

Direct emission access must reproduce the sequential engine's
authorized landing record.

The motion model does not depend on field selection or seed.

## 6. Reference surface

For raw phase p, climb step j, total climb steps N,
absolute tick t and seed s:

height_shift = floor(Q*j/(4*N))
time_shift = (t mod 4096)*5*(Q/4096)
hue = (p + height_shift + time_shift + s) mod Q

brightness = 128 + floor(127*j/N)

Reject N = 0 or j > N.

Define:

sector = floor(6*hue/Q)
fraction = (6*hue) mod Q
up = floor(brightness*fraction/Q)
down = brightness - up

With B = brightness, the six RGB sectors are:

0: (B, up, 0)
1: (down, B, 0)
2: (0, B, up)
3: (0, down, B)
4: (up, 0, B)
5: (B, 0, down)

Every brightness level B has 6*B distinct colors.

The union over brightness levels 128 through 255 contains:

6*sum(B, B=128..255) = 147072 colors.

The upper rim has brightness 255 and K = 1530 colors.

The reference field produces complementary opposite colors.

That restriction belongs to the reference formula, not the
original geometric mechanism.

## 7. Experimental field registry

| Identifier | Spatial differential | Temporal differential | Common pulse |
|---|---|---|---|
| Reference field | No | No | No |
| wave-a-v1 | Yes | No | No |
| wave-b-v1-beta2 | Yes | Beta 2 | No |
| wave-b-v1-beta7 | Yes | Beta 7 | No |
| wave-b2-v1-beta2 | Yes | Beta 2 | Yes |
| wave-b2-v1-beta7 | Yes | Beta 7 | Yes |

The four B-family identifiers are exposed by WaveBField.

Candidate C remains a mathematical comparison model.

Reference is a descriptive label, not a newly registered ID.

B2/7 is the preferred experimental research candidate.
B2/2 remains a comparison candidate.

No experimental field becomes the default automatically.

## 8. Seed decomposition

For a 32-bit seed s:

u = high unsigned 16 bits
v = low signed 16 bits
b = most significant bit of s

Thus:

0 <= u < L
-L/2 <= v < L/2
b belongs to {0,1}

For upper-rim modular equations, v may equivalently be
interpreted as an unsigned residue modulo L.

For the full surface spatial product, the signed interpretation
of v is required.

Define the raw spatial triangle:

G_raw(p) = H - 2*min(p,Q-p)

Its normalized ideal value is:

G(p) = G_raw(p)/H

G(0) = 1
G(H) = -1

The spatial function is periodic and antipodally antisymmetric.

## 9. Candidate A

Candidate A modifies the effective reference-field seed:

differential = v*L

displacement = trunc(differential*G_raw(p)/H)

effective_seed = (u*L + displacement) mod Q

The reference color quantizer is applied using this effective seed.

At the two authorized ordinary upper-rim endpoints:

x(t) = (L/4 + 80*t + u + v) mod L

y(t) = (3*L/4 + 80*t + u - v) mod L

The upper-rim color ranks are:

rank_A = floor(K*x(t)/L)
rank_C = floor(K*y(t)/L)

The two endpoint coordinates vary independently subject
to their parity constraint.

No dot-specific color function is used.

## 10. Candidate B temporal differential

Let r = t mod L.

Define the periodic triangular wave:

W(t) = min(r,L-r)

W(0) = 0
W(32768) = 32768
W(65536) = 0

The ideal wave is continuous and piecewise linear.
At integer ticks it changes by exactly one unit per tick.

For Candidate B:

differential = (v + beta*W(t))*L

The effective seed is evaluated using the same signed spatial
displacement convention as Candidate A.

Do not reduce the differential modulo L before multiplying
by the spatial triangle.

For ordinary upper-rim landings:

x(t) = (L/4 + 80*t + u + v + beta*W(t)) mod L

y(t) = (3*L/4 + 80*t + u - v - beta*W(t)) mod L

The time-varying differential breaks the constant relative
coordinate displacement of Candidate A.

It does not eliminate the two-to-one seed kernel.

## 11. Candidate B2 seed modulation

Define the delayed common pulse:

J(t) = max(0,min(r-L/2,L-r))

J(0) = 0
J(32768) = 0
J(49152) = 16384
J(65536) = 0

The pulse is periodic, continuous in its ideal extension,
and piecewise linear.

Its adjacent integer samples differ by at most one.

Candidate B2 uses:

effective_seed =
    (u*L + b*J(t)*L + displacement) mod Q

At ordinary upper-rim landings:

x(t) =
    (L/4 + 80*t + u + v + beta*W(t) + b*J(t)) mod L

y(t) =
    (3*L/4 + 80*t + u - v - beta*W(t) + b*J(t)) mod L

The pulse is a common surface hue displacement.
It does not depend on dot identity.

It uses a bit already present in the original 32-bit seed.

No extra seed information has been introduced.

## 12. Shared-surface invariants

All implemented fields use one color function evaluated
independently at each dot's actual position.

Swapping the two authorized terminal positions swaps the
two RGB components.

The ordered output remains A.rgb followed by C.rgb.

The fixed frustum geometry, transfer time, climb time,
angular separation and landing gate remain unchanged.

All implemented fields retain the reference RGB quantizer.

Their global surface alphabet remains 147072 colors across
supported brightness levels, positions, ticks and seeds.

For B and B2, this follows from the unchanged quantizer upper
bound and the reachable palette when W(t) and J(t) are zero.

This does not claim that all surface colors are simultaneously
reachable at every fixed position and tick.

Continuous underlying hue laws are distinct from their
discrete, quantized RGB samples.

## 13. Upper-rim lattice and kernel

Define unshifted seed coordinates:

X = (u+v) mod L
Y = (u-v) mod L

Then X and Y have identical parity.

The linear seed map has determinant -2.

Because L is a power of two, its kernel contains exactly
two elements.

The two seeds for one reachable coordinate pair differ by:

ALIAS = 0x80008000

For any seed s:

alias(s) = s XOR ALIAS

The number of reachable coordinate pairs is:

L*L/2 = 2147483648

The two branches distinguished by b each contain exactly
one representative for every reachable coordinate pair.

A common translation of both coordinates preserves parity.

Consequently B2 retains the same pointwise coordinate
multiplicity even while the pulse is active.

## 14. Exact color alphabet and multiplicity

For upper-rim rank k:

I(k) = [ceil(k*L/K), ceil((k+1)*L/K))

There are 1530 disjoint intervals.

254 intervals have width 42.
1276 intervals have width 43.

Every rank interval contains both coordinate parities.

Therefore every ordered combination of two upper-rim ranks
is reachable for Candidates A, B and B2 at a specified
ordinary landing.

Pointwise ordered pair count:

1530^2 = 2340900

Exact seed multiplicities over the complete pair alphabet:

| Compatible seeds | Number of ordered pairs |
|---:|---:|
| 1764 | 64516 |
| 1806 | 648208 |
| 1848 | 814088 |
| 1850 | 814088 |

The pair counts sum to 2340900.

The multiplicity-weighted sum is 4294967296 seeds.

This distribution was independently enumerated for Candidate A.

Its extension to B and B2 follows from the same parity lattice
and the bijective coordinate translations within each seed branch.

The M7g inverse tests independently check selected B/B2
single-pair candidate sets.

Pointwise reachability must not be confused with independent
selection of successive emissions.

## 15. Consecutive-prefix capacity

The sequence family consists of all distinguishable ordered
RGB-pair vectors for a fixed recipe, field, prefix length,
and shared 32-bit seed.

The empty prefix has capacity one.

For each endpoint independently, translate its quantizer
boundaries back to first-landing coordinates for every index.

The sorted union partitions the coordinate circle into
half-open integer intervals.

For these models, an individual first-observation rank
interval is short enough that its intersections with later
translated intervals cannot produce repeated disconnected
rank-vector classes within that first interval.

Each partition interval therefore describes a distinct
endpoint rank vector.

Let:

mA = number of A partition classes
mC = number of C partition classes

eA, oA = counts of even and odd singleton A classes
eC, oC = counts of even and odd singleton C classes

Every nonsingleton integer interval contains both parities.

Only opposite-parity singleton combinations are unreachable.

The exact compatible sequence-class count is:

C = mA*mC - eA*oC - oA*eC

For the symmetric Candidate A partitions:

C = m*m - 2*e*o

For B2, before the pulse is observable, use the same
base-class count as Candidate B.

## 16. Exact saturation and symmetry breaking

Candidate B base-capacity results:

| Cycle | Beta | Previous prefix | Previous capacity | Saturation | Saturated capacity |
|---:|---:|---:|---:|---:|---:|
| 256 | 2 | 63 | 2147215324 | 64 | 2147483648 |
| 256 | 7 | 76 | 2147483396 | 77 | 2147483648 |
| 255 | 2 | 56 | 2147295148 | 57 | 2147483648 |
| 255 | 7 | 52 | 2143310048 | 53 | 2147483648 |

Saturated partition class counts:

| Cycle | Beta | A classes | C classes |
|---:|---:|---:|---:|
| 256 | 2 | 65536 | 65536 |
| 256 | 7 | 65536 | 65500 |
| 255 | 2 | 65336 | 65536 |
| 255 | 7 | 62576 | 65536 |

A partition need not be entirely singleton if the opposite
endpoint's parity resolves its remaining ambiguity.

For both calibrated recipes, the first 128 emissions
have J(t) = 0.

Thus all previously established base-class distinctions
are preserved.

At emission 129:

fixed-v1: t = 33024, J(t) = 256
shifted-v1: t = 32895, J(t) = 127

The two aliased seeds have different b values.

Their endpoint coordinates now differ by J(t).

The maximum quantizer interval width is 43.

Both displacements exceed that width, including circular
boundary considerations.

The exhaustive 65536-coordinate displacement test found
zero same-rank collisions for either displacement.

By emission 128, each base sequence class contains exactly
the two kernel-related seeds.

Emission 129 separates them.

Therefore for both implemented B2 frequencies:

C_B2(128) = 2147483648
C_B2(129) = 4294967296

This is exact global prefix capacity, not a sampled estimate.

Saturation remains permanent for longer consecutive prefixes.

The claim applies to prefixes beginning with emission one.
Arbitrary sparse observations require the inverse API.

## 17. Family capacity comparison

| Field | Fixed maximum | Fixed saturation | Shifted maximum | Shifted saturation |
|---|---:|---:|---:|---:|
| Reference | 12240 | 8 | 3133440 | 2048 |
| Candidate A | 149817600 | 8 | 2147483648 | 66 |
| B/2 | 2147483648 | 64 | 2147483648 | 57 |
| B/7 | 2147483648 | 77 | 2147483648 | 53 |
| B2/2 | 4294967296 | 129 | 4294967296 | 129 |
| B2/7 | 4294967296 | 129 | 4294967296 | 129 |

Selected prefix capacities:

| Prefix | Fixed A | Shifted A | Fixed B/7 | Shifted B/7 |
|---:|---:|---:|---:|---:|
| 1 | 2340900 | 2340900 | 2340900 | 2340900 |
| 8 | 149817600 | 139420800 | 147150600 | 149817600 |
| 16 | 149817600 | 505699200 | 547835400 | 540803040 |
| 32 | 149817600 | 1835954468 | 1740617440 | 1476381956 |
| 64 | 149817600 | 2146875248 | 2147474756 | 2147483648 |
| 128 | 149817600 | 2147483648 | 2147483648 | 2147483648 |

B2 has the corresponding B-family capacities through
emission 128, then reaches the full seed domain.

The minimum fixed-width selector requirement is:

bits = ceil(log2(C))

Implement this using integer bit length of C-1.

The empty prefix requires zero selector bits.

These are selector payload requirements only.
They exclude recipe, field, length and framing costs.

## 18. Temporal period

A temporal period describes repetition for a fixed seed.

It is different from prefix capacity across all seeds.

Reference and Candidate A sampled periods:

P = 4096/gcd(4096,T)

For fixed-v1, P = 16.
For shifted-v1, P = 4096.

Candidate B and B2 sampled periods:

P = L/gcd(L,T)

For fixed-v1, P = 256.
For shifted-v1, P = 65536.

The B-family formula supplies an upper bound directly.

For the implemented beta values and both seed branches,
the half-period displacement checks establish that the
half-period is not a color-pair period.

The candidate periods are powers of two.

A smaller fundamental period would divide the half-period.

Thus the stated sampled periods are exact for the
implemented configurations.

Do not generalize this exact-period result to arbitrary
untested frequencies or mechanical recipes.

A repeated individual pair does not establish repetition
of the entire sequence.

## 19. Candidate A complete temporal histogram

Fixed-v1 has exactly 16 distinct pairs per seed.

For shifted-v1, the reduced temporal orbit enumeration
contains 524288 classes, each representing 8192 seeds.

The complete verified histogram is:

N_classes(1530) = 256

N_classes(d) = 512
for d = 1532,1534,...,3058

N_classes(3060) = 132864

Number of bins: 766
Number of orbit classes: 524288
Number of represented seeds: 4294967296
Weighted diversity sum: 1304686080

Mean diversity:

1304686080/524288 = 2488.4912109375

This is a finite exact enumeration of an analytically
reduced domain, not an enumeration of billions of complete
individual seed trajectories.

The full CSV is preserved at:

docs/vision-evidence-m7d/temporal-distribution.csv

## 20. B-family temporal diversity

The eight-seed verification set is:

00000000
00000001
00004000
00008000
12345678
abcdef01
ffffffff
80008000

| Field | Fixed sampled range | Shifted sampled range |
|---|---:|---:|
| A | 16 | 1530-3060 |
| B/2 | 224 | 65060-65096 |
| B/7 | 241 | 65059-65094 |
| B2/2 | 224-255 | 65060-65121 |
| B2/7 | 241-256 | 64945-65093 |

Candidate A also has the independently verified full-domain
histogram in the preceding section.

The B-family ranges are sampled results over full periods
for the eight listed seeds.

They are not exhaustive global minima or maxima.

The Rust full-period oracle compared 2105344 emitted pairs.

The stronger temporal diversity of B2 does not imply
additional information beyond its 32-bit seed domain.

## 21. Candidate C mathematical control

Candidate C uses direct RGB-channel waves.

Split the seed into four bytes a0,a1,a2,a3.

Define:

r = (256*a + k*t) mod L

V(a,k,t) = floor(min(r,L-1-r)/128)

At the ordinary upper-rim endpoints:

A_R = V(a0,1,t)
A_G = V(a1,3,t)
C_R = V(a2,5,t)
C_G = V(a3,7,t)

At either endpoint:

B = 255 - floor((R+G)/2)

The proposed common surface interpolates red and green
between endpoint values using the spatial triangle.
Blue is derived after interpolation.

For any fixed tick, each channel mapping is a permutation
of the 256 seed-byte values.

This follows from the 128 ascending and 128 descending
samples occupying opposite output parities.

The complete remainder-by-byte permutation test verified
65536 cases.

Therefore Candidate C has:

65536 upper-rim colors
4294967296 pointwise ordered pairs
Full seed distinguishability after one emission

The half-period channel complement test passed 65536 cases.

Sampled temporal diversity:

fixed-v1: 256
shifted-v1: 3316-6632

Sampled periods:

fixed-v1: 256
shifted-v1: 65536

These results describe the mathematical endpoint model.

Candidate C has no Rust surface implementation.
Its complete height-dependent color law and resource costs
remain unverified.

The underlying continuous extension is a proposed
piecewise-linear interpolation of the channel samples.

Candidate C changes the palette and is a useful control,
not a directly equivalent replacement for the hue fields.

## 22. Canonical sequence indexing

The reference SequenceIndex and experimental wave indexes
remain separate.

Candidate A API:

WaveSequenceIndex::new(recipe_id,length)
sequence_count()
selector_bits()
rank_for_seed(seed)
seed_for_rank(selector)
canonical_seed(seed)

B-family API:

WaveBSequenceIndex::new(recipe_id,field,length)
recipe_id()
field()
length()
effective_length()
base_length()
cycle_ticks()
class_counts()
seed_bit_observable()
sequence_count()
selector_bits()
rank_for_seed(seed)
seed_for_rank(selector)
canonical_seed(seed)

The B-family index constructs separate A and C partitions.

Within each A class, only parity-compatible C classes
participate in the lexicographic sequence-class order.

Row-prefix sums provide a dense numerical address space.

For rank inversion, choose a compatible parity, then
the first coordinate of that parity in each interval.

Solve the modular coordinate equations for a representative
seed, selecting the branch with b = 0 when unsplit.

After B2 saturation:

selector = 2*base_selector + b

Every original seed has its own canonical selector.

For saturated B2:

seed_for_rank(rank_for_seed(s)) = s

Before saturation, distinct seeds may have identical
selectors because they generate identical requested prefixes.

A canonical representative is not necessarily the numerically
smallest seed in an unsaturated sequence class.

The empty prefix uses selector zero and representative seed zero.

Invalid selectors are rejected.

Index construction stops refining after the proven saturation
boundary and uses storage linear in the coordinate lattice,
not in the full sequence-family cardinality.

The requested prefix length still requires valid clock arithmetic.

Selector semantics are specific to the exact recipe, field,
length, ordering convention and version.

## 23. Inverse mathematics

Candidate A provides:

wave_seed_constraints
inverse_wave_emissions
WaveSeedSet
WaveObservation
WaveTimingMatches

The B family provides:

wave_b_seed_constraints
inverse_wave_b_emissions
WaveBSeedSet
WaveBSeedBranch

Observations include a positive emission index and an
ordered six-byte RGB pair.

Arbitrary sparse, repeated and nonconsecutive observation
indices are supported within the checked clock domain.

For each observation:

1. Calculate its exact emission tick.
2. Convert both valid RGB colors into upper-rim ranks.
3. Recover their half-open coordinate intervals.
4. Subtract known temporal offsets modulo L.
5. Intersect with existing coordinate constraints.
6. Count compatible coordinate pairs using parity.

Candidate A has two seeds per compatible coordinate pair.

For B and B2, use two explicit seed-bit branches.

In each branch, its bit-dependent temporal displacement
is known exactly.

Let EA,OA,EC,OC be coordinate parity counts in a branch.

That branch contains:

EA*EC + OA*OC

compatible seeds.

Total compatible seeds are the sum over both branches.

No observations leave all 4294967296 seeds available.

Duplicate observations do not change the feasible set.

Conflicting observations may produce an empty set.

Invalid colors and clock overflow are errors, even if an
earlier observation has already made the feasible set empty.

A deterministic representative seed is returned when
the feasible set is nonempty.

It need not be the numerically smallest compatible seed.

Timing inversion returns all matching positive emission
indices in one complete sampled period.

The B-family timing implementation performs bounded
coordinate enumeration of at most 65536 emission indices.

It does not simulate all intermediate physical ticks.

## 24. Reproducibility and implementation map

Core source paths under crates/k8dnz-core/src/vision:

dynamics.rs
recipe.rs
field.rs
emission.rs
wave_field.rs
wave_b_field.rs

Mathematical source paths under vision/math:

alignment.rs
closed_form.rs
period.rs
inverse.rs
capacity.rs
representation.rs
sequence.rs
descriptor.rs
wave_sequence.rs
wave_inverse.rs
wave_b_sequence.rs
wave_b_inverse.rs

The reference CLI remains the vision binary.

The existing reference representation CLI is vision_repr.

The experimental fields are separate Rust adapters.
They have not been promoted to default CLI or descriptor behavior.

No new production descriptor format was introduced during M7.

## 25. Versioning and descriptor boundaries

Preserve existing K8T1 and K8S1 meanings.

K8T1 is the established reference timing representation.

K8S1 contains the reference recipe identifier, requested
sequence length and canonical reference selector.

Existing stored data must remain decodable according to
its original format semantics.

Do not silently interpret an existing reference selector
as a wave-field selector.

Any future experimental-field descriptor requires:

- An explicit new format or version.
- Unambiguous recipe and field identifiers.
- Exact sequence length.
- Defined selector ordering and payload width.
- Canonical padding and byte order.
- Range and clock validation.
- Output-size limits.
- Complete framing and metadata accounting.

No new format is authorized by this document.

## 26. Verification ledger

| Checkpoint | Workspace passed | Failed | Ignored |
|---|---:|---:|---:|
| M6 | 352 | 0 | 1 |
| M7a | 358 | 0 | 1 |
| M7b | 365 | 0 | 1 |
| M7c | 372 | 0 | 1 |
| M7d | 376 | 0 | 1 |
| M7e | 385 | 0 | 1 |
| M7f | 394 | 0 | 1 |
| M7g | 414 | 0 | 1 |

Counts represent test executions across workspace targets,
not necessarily distinct source-level test functions.

The ignored test is the explicit M6 release benchmark.

M7g.6a:

8 targeted tests passed.
65536 temporal invariant ticks.
16000 independent surface oracle cases.
49056 mechanical landing-gate checks.
8256 seed-alias comparisons.
2105344 complete-period RGB oracle comparisons.

M7g.6b:

7 targeted tests passed.
96 exact capacity cases.
1060416 row-boundary probes.
237272 selector round-trip probes.
611616 actual sequence-pair comparisons.

M7g.6c:

5 targeted tests passed.
120 sparse-observation oracle cases.
221378 single-pair candidate witnesses.
40 saturated seed recovery cases.
1315840 temporal oracle pairs.
200 temporal inverse queries.

M7g.6d:

57 workspace test suites.
414 passed.
0 failed.
1 intentionally ignored.
20 protected source fingerprints matched.
24 evidence files verified.

Reference stream length: 96 bytes.

Reference stream SHA-256:

e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6

Verified toolchain:

rustc 1.96.1
cargo 1.96.1

The M7g full-regression evidence is preserved at:

docs/vision-evidence-m7g/

Earlier M7d, M7e and M7f evidence remains separately
preserved and must not be rewritten.

## 27. Performance and resource interpretation

Observed targeted release integration execution times
on the current development machine:

M7g.6a: 0.73 seconds
M7g.6b: 0.20 seconds
M7g.6c: 0.19 seconds

These are test-suite execution times, not standalone
per-operation production benchmarks.

They exclude compilation time.

The index avoids storing billions of sequence vectors.

The inverse avoids enumerating all 32-bit seeds.

A full comparative memory and runtime benchmark of all
field families has not been completed.

Candidate C runtime costs remain unmeasured.

## 28. Mathematical conclusions

The reference complementarity constraint is not required
by the reconstructed motion.

Spatial seed decomposition expands the pointwise ordered
pair alphabet.

The original Candidate A seed map has a two-element kernel.

Temporal differential modulation increases per-seed
temporal diversity without adding seed information.

A delayed common pulse separates the remaining seed alias.

For both calibrated recipes and both implemented frequencies,
B2 reaches complete 32-bit seed distinguishability at
consecutive emission 129.

The field, sequence index and inverse implementation have
passed independent mathematical and forward-replay checks.

A period, pointwise alphabet, per-seed diversity and
global sequence-family capacity measure different properties.

None may be substituted for another.

## 29. Limitations and falsification

The reconstructed equations are provisional interpretations
of the original vision.

The numerical parameters are not claimed to have been
specified by the original account.

The model does not establish a physical force law.

The role of the hum remains unresolved.

The optional visual review remains deferred.

The B-family global temporal-diversity histogram has not
been exhaustively derived or enumerated.

The implemented inverse does not recover unknown mechanical
recipes or an unknown field identifier.

The field identifiers and frequencies tested here do not
establish properties of all possible parameter combinations.

No independent-data compression advantage has been established.

For any fixed recipe, field and output length, a 32-bit seed
can select at most 4294967296 distinct output sequences.

A generated sequence may be much longer than its seed,
but its length does not imply additional selectable information.

No universal lossless compressor can map every arbitrary
input to a strictly shorter unique representation.

Generated-stream replay is a positive control, not proof
of arbitrary-data compression.

## 30. Decision and research boundary

M7's intended mathematical implementation scope is complete.

Retain all implemented field families and the original
reference implementation.

Use B2/7 as the preferred experimental comparison candidate.

Retain B2/2 as a second experimental candidate.

Keep Candidate C as a mathematical control.

Do not replace the default reference field.

No compression optimization, ARK, ApexTrace, timemap,
Genesis fitting or new artifact development is authorized
by this milestone.

M8 requires explicit user approval.

If authorized, M8 must use independently frozen data,
honest total-bit accounting, source-independent decoding,
negative controls and conventional comparison baselines.

The development priority remains faithful mechanism
reconstruction and mathematical correctness.

