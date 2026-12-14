# M8.3a — Exact Bounded Joint Seed-Time Addressability

Specification: vision-m8-joint-union-oracle-v1

## Objective

Establish an exact bounded reference oracle for the union of
reachable ordered emission sequences across a finite seed set.

## Domain

A fixed recipe and field are shared by every seed.

Each seed supplies a deterministic source prefix of equal
horizon H, containing authorized emissions only.

A schedule selects m strictly increasing one-based indices
from the source prefix.

Bounds:

- 1 to 16 distinct seeds
- Horizon H between 0 and 16
- Selection length m between 0 and H
- Maximum 205920 tagged schedules

Repeated source streams are permitted.
Repeated seed identifiers are rejected.

## Capacity

S(H,m) = binomial(H,m)

D_s = distinct reachable outputs for seed s.

D_joint = cardinality of the union of all seed domains.

max(D_s) <= D_joint <= sum(D_s) <= |K| * S(H,m)

Tagged schedule redundancy:

    |K| * S(H,m) - D_joint

Within-seed schedule redundancy:

    |K| * S(H,m) - sum(D_s)

Cross-seed domain redundancy:

    sum(D_s) - D_joint

The number of outputs supported by multiple seeds is measured
separately from cross-seed domain redundancy.

## Canonical representation

Outputs are ordered lexicographically.

The zero-based output position is its joint rank.

The canonical seed is the smallest unsigned seed identifier
capable of producing the output.

The canonical schedule is the lexicographically earliest valid
one-based schedule for that seed.

All supporting seeds and their earliest schedules are retained
by the research oracle.

The canonical rank is packed using the accepted M8.2c
big-endian selector representation.

## Equivalence

Two seed domains are equivalent for a specified H and m if
their reachable output sets are identical.

Equivalence does not imply equality of the complete generated
streams or equivalence at other horizons or selection lengths.

Pairwise intersections do not generally determine a union
of three or more seed domains.

## Verification

The implementation enumerates increasing schedules recursively.

An independent verification oracle enumerates subset bitmasks,
constructs their outputs and explicitly minimizes witnesses.

Reduced-domain tests examine every ordered pair of binary
source streams of equal length from zero through four.

Production tests use two accepted recipes, four accepted fields,
nine seed values, horizon eight and every selection length.

The accepted M8.2b single-seed index is an additional
independent capacity comparison.

## Scope

This is a deliberately bounded exhaustive research oracle,
not a production codec.

Seed context and metadata costs remain outside selector payload
measurements.

The seed domain is finite and explicitly supplied. No result
is extrapolated to the entire 32-bit seed space.

No original mechanical, geometric, timing or field code changes
are authorized by this specification.

No arbitrary-data compression advantage is claimed.
