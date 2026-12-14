K8DNZ / Cadence Algorithm
=========================

M7i-v1: Scheduled Observation and Seed Recovery
------------------------------------------------

Status: Verified in an isolated workspace.
Predecessor: M7h-v1.
Production source changes: None.
Seed width: 32 bits.
Core arithmetic: Fixed-point integers and modular arithmetic.

1. Purpose
----------

M7i investigates whether predetermined subsets of authorized
Cadence emissions can uniquely distinguish every possible
32-bit seed without requiring observation of the complete
emission prefix.

The observation schedule is fixed and known to the observer.
It is not selected using the unknown seed.

The experiment does not modify mechanical trajectories,
geometry, emission gates, color-field equations, or existing
descriptor formats.

2. Mechanical invariants
-------------------------

- The frustum remains stationary.
- A and C counter-rotate independently during free orbit.
- Transfer requires simultaneous exact inward contact.
- Climbing dots remain exactly half a turn apart.
- Dot identity is preserved in every ordered RGB pair.
- Emission requires a valid upper-diameter landing.
- FixedV1 cycle duration is 256 ticks.
- ShiftedV1 cycle duration is 255 ticks.
- All existing reference behavior remains unchanged.

3. Mathematical domain
-----------------------

Let:

    L = 65536
    M = 32768
    K = 1530

For seed s, define:

    u = s >> 16
    v = s & 65535
    X = (u + v) mod L
    Y = (u - v) mod L
    b = s >> 31

X and Y always share the same parity.

The seed-to-coordinate mapping has a two-element kernel
before the branch-dependent temporal pulse is considered.

The alias transformation is:

    s_alias = s XOR 0x80008000

For cycle duration T and one-based emission index n:

    r = (T * n) mod L
    w = min(r, L - r)
    p = min(max(r - M, 0), L - r)

For beta in {2, 7}, the landing offsets are:

    dA = 16384 + 80*r + beta*w + b*p
    dC = 49152 + 80*r - beta*w + b*p

All landing offsets are reduced modulo L.

Scalar palette ranks are:

    qA = floor(K * ((X + dA) mod L) / L)
    qC = floor(K * ((Y + dC) mod L) / L)

These ranks determine the ordered RGB pair using the
existing hue palette.

4. Quantization partitions
--------------------------

For rank k, the scalar boundary is:

    B(k) = ceil(k * L / K)

An observation with offset d introduces translated
boundaries:

    B(k) - d mod L

The union of boundaries across a schedule determines
the circular scalar partition.

Within a seed branch, unique recovery follows when:

- One coordinate partition has only singleton cells.
- The other has maximum cell width two.
- The same-parity restriction is enforced.

Cross-branch observation images must additionally be
disjoint.

The verified schedules satisfy both the within-branch
and cross-branch requirements.

5. Observation lower bound
---------------------------

Each scalar observation introduces at most 1530 boundaries.

Forty-two observations introduce at most:

    42 * 1530 = 64260

This is fewer than the 65536 boundaries required to
make either scalar axis completely singleton.

When both axes retain ambiguity, compatible same-parity
coordinate collisions exist within the restricted model.

Consequently, at least 43 predetermined observations
are required in the additive quantized field family
under consideration.

This is not a universal lower bound for arbitrary
color fields or adaptive observation policies.

6. Verified schedules
----------------------

Configuration          Readings   Last emission
Fixed B2/2              65        129
Fixed B2/7              65        129
Shifted B2/2 deadline   58        129
Shifted B2/7 deadline   54        129
Shifted B2/2 flexible   43        46789
Shifted B2/7 flexible   43        58704

The flexible schedules attain the observation-count
lower bound.

Their final emission indices are verified feasible
deadlines, not proven minimum deadlines.

7. Exact partition certificates
--------------------------------

Each tuple gives:

    (number of scalar cells, maximum cell width)

Configuration          Axis A       Axis C
Fixed B2/2              (65536,1)    (65536,1)
Fixed B2/7              (65536,1)    (65536,1)
Shifted B2/2 deadline   (65336,2)    (65536,1)
Shifted B2/7 deadline   (62576,2)    (65536,1)
Shifted B2/2 flexible   (52472,2)    (65536,1)
Shifted B2/7 flexible   (47944,2)    (65536,1)

Both seed branches were checked for every schedule.

8. Independent verification
----------------------------

Five integration tests passed.

The tests established:

- Six all-seed partition certificates.
- Seventy-two sampled exact seed recoveries.
- 3936 independent ordered RGB pair comparisons.
- Seventy-two alias-restoration controls.
- 328 explicit deletion collision witnesses.
- Fixed-family minimum observation certificates.
- Shifted-family deadline lower-bound certificates.

Every selected reading was removed individually.
For each removal, two distinct compatible seeds were
constructed and verified through the public inverse API.

The removed observation distinguished the witness seeds.

This establishes the indispensability of each reading
within its specific certified schedule.

The all-seed conclusions follow from the mathematical
partition reduction, not enumeration of 2^32 seeds.

9. Workspace regression
-----------------------

Test-result targets: 58
Passed: 419
Failed: 0
Ignored: 1

The ignored test is the existing explicit release
benchmark.

The original 96-byte reference stream was regenerated
and compared byte-for-byte with the accepted reference.

SHA-256:

e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6

Twenty protected source fingerprints remained unchanged.

Seventeen M7i evidence files passed manifest verification.

10. Implementation location
----------------------------

Proposed permanent repository-relative test path:

crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs

The verified test currently resides in the isolated
workspace and evidence directory.

Permanent installation in the live repository has
not yet occurred.

11. Information accounting
---------------------------

A fixed observation schedule defines a deterministic
mapping from at most 2^32 seeds.

Complete seed distinguishability therefore represents
32 bits of selectable seed information.

Increasing emission count or elapsed time does not
increase the information content of a fixed seed.

The current result concerns observability, inversion,
and mathematical structure.

No arbitrary-data compression result is claimed.

12. Research limitations
-------------------------

The following remain unresolved:

- Earliest feasible deadline for 43 through 53 readings.
- Exact observation-time Pareto frontier.
- Adaptive observation complexity.
- Robustness to missing or corrupted observations.
- Original-vision visual verification.

The current mathematical results assume exact colors,
known field parameters, known emission indices, and
predetermined observation schedules.

13. Next milestone
------------------

M7j: Observation-Time Optimization.

Determine the earliest possible final emission for each
permitted observation budget between 43 and 54 for
ShiftedV1 B2/7.

Use exact integer arithmetic, constructive schedules,
independent partition certificates, and rigorous
infeasibility bounds.

Distinguish verified feasible upper bounds from proven
global minima.

Preserve the original mechanism, field definitions,
seed budget, reference stream, and descriptor semantics.

P4 visual verification remains deferred.

M8 independent-data experiments remain unauthorized.
