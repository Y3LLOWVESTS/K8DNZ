# K8DNZ — M7j: Observation–deadline frontier

## Status

Research version: M7j-v1.

The observation schedules and their production API controls were
verified through M7j.5. Full reproduction acceptance is recorded
separately under docs/vision-evidence-m7j/m7j6/.

## Scope

This investigation concerns deterministic recovery of one shared
unknown 32-bit seed using ordered RGB color-pair observations.

The recipe, field law, time origin and predetermined observation
indices are known.

The studied fields are B2/2 and B2/7 under shifted-v1, with a
cycle duration of 255 ticks.

The physical mechanism and production color-field equations
were not modified by this investigation.

## Mathematical model

Let L = 65536, M = 32768 and K = 1530.

For seed s, define:

    u = s >> 16
    v = s & 65535
    b = u >> 15

    X = (u + v) mod L
    Y = (u - v) mod L

X and Y have equal parity.

The branch bit b distinguishes the two seeds associated with
each admissible coordinate pair.

For one-based emission index n:

    r = (255 * n) mod L
    W = min(r, L - r)
    J = max(0, min(r - M, L - r))

For beta in {2, 7}:

    dA = L/4 + 80*r + beta*W + b*J
    dC = 3*L/4 + 80*r - beta*W + b*J

The two palette ranks are:

    qA = floor(K * ((X + dA) mod L) / L)
    qC = floor(K * ((Y + dC) mod L) / L)

The palette maps each rank to a unique full-brightness RGB
perimeter color.

The emitted pair preserves A and C identity.

## Scalar coverage reduction

A scalar partition is formed by the translated quantization
boundaries contributed by the selected observations.

Within each branch, injectivity on the same-parity lattice
requires one scalar partition to have maximum width one and
the other to have maximum width at most two.

Full scalar resolution is equivalent to coverage of a circular
domain of length 32768 by intervals of width 765.

For scalar offset d, the transformed interval start is:

    t = (-765 * d) mod 32768

Maximum scalar width two is equivalent to covering the same
domain using intervals of width 1530 starting at:

    (t - 765) mod 32768

The transformation is exact and integer-only.

## Observation-count minimum

At least one scalar axis must be fully resolved within each
seed branch.

The full scalar coverage requirement implies:

    minimum readings >= ceil(32768 / 765) = 43

M7i established feasible 43-reading schedules for both shifted
fields, making this lower bound attainable.

This result is specific to the investigated model and does
not establish a universal minimum for arbitrary color fields.

## Cross-branch separation

A pulse spread greater than 84 is sufficient to separate
the two seed branches.

A constant pulse cannot separate them because the shared
coordinate translation preserves the parity constraint.

Pulse spreads between 1 and 84 are not generally classified
by these two conditions alone.

## Observation–deadline frontier

For observation budget m, define H_min(m) as the smallest
maximum selected emission index among globally injective
predetermined schedules containing at most m observations.

The final frontier contains 28 budget rows.

Canonical bounds:

    docs/vision-evidence-m7j/m7j4/frontier-bounds.csv

Canonical constructive witnesses:

    docs/vision-evidence-m7j/m7j4/certified-schedules.csv

The lower endpoint excludes all earlier deadlines under
the stated model.

The upper endpoint is supported by a specific feasible
observation schedule.

An exact optimum is claimed only where the two bounds agree.

## Established exact results

For B2/2:

    Minimum observation count: 43
    Earliest possible deadline: emission 129
    Minimum budget at that deadline: 58
    Corresponding tick: 32895

For B2/7:

    Minimum observation count: 43
    Earliest possible deadline: emission 129
    Minimum budget at that deadline: 54
    Corresponding tick: 32895

The 43-reading optimal deadlines remain unresolved.

Their certified bounds are:

    B2/2: 3156 <= H_min(43) <= 29650
    B2/7: 8671 <= H_min(43) <= 58704

## Research stages

### M7j.1

Exact circular coverage mathematics and scalar deadline bounds.

The greedy covering algorithm was checked against exhaustive
small-domain cases.

### M7j.2

Coupled constructive schedule searches.

25 of 28 upper bounds improved.

Every accepted schedule was independently certified through
the original scalar partitions and sufficient pulse separation.

### M7j.3

Mandatory-observation discovery and propagation.

Each observation was assessed for its ability to participate
in a complete scalar cover under the available budget.

All four full-axis configurations were considered.

16 of 28 lower bounds improved.

### M7j.4

Bounded combinatorial search using coverage clauses, disjoint
requirement packing and additional necessary-condition cuts.

Search limits:

    Maximum horizon: 1024
    Maximum nodes per orientation: 6000
    Maximum probes per budget: 5

Observed outcomes:

    Probes: 110
    Feasible: 0
    Impossible: 0
    Unresolved: 110
    Improved lower bounds: 0
    Improved upper bounds: 0

No new optimality claim resulted from this stage.

All previous bounds and witnesses were preserved.

Resource exhaustion is not evidence of impossibility.

### M7j.5

Permanent production Rust API integration tests.

    Frontier rows: 28
    Seed recovery cases: 336
    Independent ordered RGB comparisons: 16608
    Alias rejection checks: 336
    Order and duplicate controls: 336

The five M7i integration tests were also permanently installed.

Combined M7i and M7j public API verification:

    Seed recovery cases: 408
    Independent ordered RGB comparisons: 20544
    M7i individual observation deletion witnesses: 328

These finite API tests corroborate the mathematical certificates.
They do not themselves constitute exhaustive enumeration of
all 2^32 seeds.

## Reproduction

From the repository root, with the Rust toolchain and locked
Cargo dependencies available:

    bash scripts/verify_m7j_api.sh

Complete reproduction:

    bash scripts/reproduce_m7j.sh

Reproduction excluding the inconclusive M7j.4 search:

    bash scripts/reproduce_m7j.sh --quick

Quick reproduction does not satisfy the full M7j.6 acceptance
gate.

Historical evidence is retained without modification.

Generated logs and executables remain within ignored
repository-local directories.

The reproduction runner uses a source snapshot without Git
metadata. This is not a substitute for verifying that all
required files are actually tracked in a published checkout.

## Limitations

26 frontier rows remain bounded rather than exact.

The current results do not establish arbitrary-data
representation, information creation or general compression.

The original-vision visual fidelity review remains pending.

Further optimization is deferred rather than declared complete.

M8 independent-data investigation remains unauthorized.
