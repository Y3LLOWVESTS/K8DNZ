# K8DNZ — M8 Independent-Data Research

Specification: vision-m8-v1
Parent milestone: M7j-v1
Status: authorized; verification pending

## Objective

Investigate exact mathematical addressability and reversible
information representation through selectable emission indices
in the established Cadence mechanism.

Addressability, representability, and compression efficiency
are separate properties.

No independent-data compression advantage is assumed.

## Protected foundation

Preserve the fixed-frustum geometry, dynamics, field definitions,
reference streams, inverse mathematics, existing observations,
certificates, and historical research evidence.

No further visual verification is required.

No production engine changes are authorized by this patch.

## Information models

Model A: selectable seed and fixed observation schedule.
Model B: fixed seed and selectable observation schedule.
Model C: jointly selectable seed and observation schedule.

M8.1 investigates Model B exclusively.

## Exact definitions

G_s(n) is the ordered six-byte RGB pair emitted at the one-based
valid emission index n under a fixed recipe, field, and seed.

H is the finite emission horizon.
m is the number of selected emissions.

Valid schedules satisfy:

    1 <= n_1 < n_2 < ... < n_m <= H

The schedule count is:

    S(H,m) = binomial(H,m)

D_s(H,m) counts distinct reachable ordered outputs.

Repeated RGB pairs have identical symbol identity regardless
of their emission times.

A_s(H) counts distinct RGB pairs in the available prefix.

The following bounds must hold:

    D_s(H,m) <= S(H,m)
    D_s(H,m) <= A_s(H)^m

The empty sequence has exactly one distinct output.

If m exceeds H, the reachable count is zero.

## Counting recurrence

F(i,k) counts distinct length-k subsequences among the first
i emissions.

    F(i,0) = 1
    F(0,k) = 0 for k > 0

For a previously unseen symbol:

    F(i,k) = F(i-1,k) + F(i-1,k-1)

If its previous occurrence was at position p:

    F(i,k) = F(i-1,k)
             + F(i-1,k-1)
             - F(p-1,k-1)

Then:

    D_s(H,m) = F(H,m)

Use checked u128 arithmetic.

Subtract duplicate contributions before addition.

Exact counting horizons are limited to 128 emissions.
Larger horizons must be explicitly rejected.

## Canonical schedule

Select the earliest available occurrence of each requested
symbol strictly after the preceding selected occurrence.

The resulting schedule is lexicographically earliest.

If this process fails, no valid increasing schedule exists
within the specified horizon.

Replay rejects zero, repeated, decreasing, and out-of-range
indices.

## Information accounting

For C positive distinguishable alternatives:

    bits(C) = ceil(log2(C))

Compare:

    schedule_bits = bits(S(H,m))
    reachable_bits = bits(D_s(H,m))
    direct_block_bits = bits(A_s(H)^m)
    direct_symbol_bits = m * bits(A_s(H))
    raw_rgb_bits = 48 * m

These values are theoretical selector widths, not complete
artifact sizes.

M8.2 must implement and verify rank and unrank before claiming
an achieved reachable-sequence representation.

Future standalone artifacts must account for all required
decoder-essential information, including recipe, field,
seed, horizon, length, and format metadata unless established
as shared fixed context.

No target corpus or hidden decoder state is permitted.

## Frozen experiment matrix

Recipes:

    fixed-v1
    shifted-v1

Fields:

    wave-b-v1-beta2
    wave-b-v1-beta7
    wave-b2-v1-beta2
    wave-b2-v1-beta7

Seeds:

    00000000
    00000001
    0000FFFF
    00010000
    12345678
    7FFFFFFF
    80000000
    80008000
    FFFFFFFF

Horizons:

    8, 16, 32, 64, 128

Selection lengths:

    0, 1, 2, 4, 8, 16

Exclude selections exceeding the horizon.

Expected configurations: 72
Expected measurement rows: 2088

Seeds remain fixed within each configuration.
The first emission index is one.
No target corpus is involved.

## Periodic addressability

If a periodic stream has period P containing A distinct
symbols, every length-m string over that alphabet is
reachable within mP emissions.

Consequently:

    D_s(mP,m) = A^m

This is a sufficient horizon, not necessarily the minimum.

M8.1 verifies the principle on a reduced synthetic stream.
Full production-period counting is deferred.

## Acceptance requirements

Exact synthetic counts.
Exhaustive reduced-domain oracle agreement.
Canonical schedule minimality.
Exact replay and unreachable-target rejection.
Arithmetic and invalid-index checks.
Production prefix oracle agreement.
Complete production experiment matrix.
Byte-identical matrix reproduction.
Protected source and evidence integrity.
Original reference fingerprint preservation.
Full workspace regression.

## Subsequent milestones

M8.2: Canonical rank and unrank.
M8.3: Joint seed-time addressability.
M8.4: Independent-data controls.
M8.5: Complete artifact accounting.
M8.6: Scientific novelty assessment.
M8.7: Research consolidation.

Compression optimization, corpus fitting, and new field
design remain suspended.
