K8DNZ — M8.2a Combinatorial Temporal Indexing
=============================================

Specification: vision-m8-colex-v1
Parent specification: vision-m8-v1
Parent milestone: M8.0-M8.1
Status: implementation pending verification

1. Objective
------------

Implement an exact reversible integer representation of strictly
increasing emission schedules.

Consume existing authorized emission records without modifying
the mechanical engine or color fields.

2. Mathematical domain
----------------------

H is the available emission horizon.
m is the number of selected emissions.

    0 <= H <= 128
    0 <= m <= H

A valid schedule contains exactly m one-based indices:

    1 <= n_1 < n_2 < ... < n_m <= H

The total number of schedules is:

    C(H,m) = binomial(H,m)

The empty schedule is valid and has rank zero.

3. Ranking
----------

Use the combinatorial number system in colexicographic order.

    rank = sum(binomial(n_i - 1,i), i=1..m)

For every valid schedule:

    0 <= rank < binomial(H,m)

Use the convention binomial(n,k)=0 when k exceeds n.

The first schedule has rank zero.
The final schedule has rank binomial(H,m)-1.

Ranking is independent of the emitted colors.

4. Unranking
------------

Beginning with k=m, find the largest admissible integer x such
that binomial(x,k) does not exceed the remaining rank.

Recover:

    n_k = x + 1

Subtract binomial(x,k), then continue with k-1 using x as the
exclusive upper bound.

Terminate with a zero remaining rank.

The recovered schedule must be strictly increasing.

5. Arithmetic
-------------

Use a checked Pascal triangle of u128 values.

The maximum supported horizon is 128.

All binomial coefficients through row 128 fit in u128.

Reject unsupported horizons, invalid selection counts,
invalid schedules, and ranks outside the admissible interval.

No floating-point arithmetic, pi, external dependencies,
or nondeterministic state is required.

6. Distinct schedule versus distinct output
-------------------------------------------

Combinatorial ranking indexes schedules, not necessarily
distinct RGB outputs.

When all emissions in a prefix are distinct, schedule-to-output
mapping is injective.

If repeated RGB pairs exist, distinct schedules may produce
identical outputs.

M8.2a must demonstrate this distinction using synthetic controls.

M8.2b will implement generalized distinct-output ranking that
remains canonical in the presence of repeated symbols.

7. Production verification
--------------------------

Reuse the frozen M8.1 matrix:

    2 recipes
    4 fields
    9 seeds
    5 horizons
    6 selection lengths where applicable

Expected configurations: 72
Expected matrix rows: 2088

For each row:

    Verify capacity against the M8.1 counting implementation.
    Verify the prefix contains distinct RGB pairs.
    Verify an independently supplied increasing schedule.
    Rank that schedule.
    Recover the schedule from its rank.
    Recover the RGB sequence from recipe, field, seed,
    horizon, selection count, and rank alone.
    Compare reconstructed RGB bytes against the original selection.
    Probe first, last, midpoint, and adjacent admissible ranks.
    Reject the first inadmissible rank.

Reproduce the accepted parent matrix counts exactly.

8. Independent oracle
---------------------

For horizons zero through sixteen, enumerate all subsets using
ascending integer masks.

Within each fixed subset cardinality, ascending mask order is
colexicographic order.

Compare the implementation against this independently enumerated
ordering for every schedule.

Expected exhaustive schedule comparisons: 131071

9. Preservation requirements
----------------------------

Verify accepted M8.1 source and evidence hashes.
Verify protected M7 mathematical source and evidence hashes.
Verify the original 96-byte reference stream.
Run the complete workspace regression.

10. Scope restrictions
----------------------

This milestone establishes an integer rank representation.

It does not establish:

    Packed binary selector size.
    Generalized distinct-output ranking.
    Independent-data compression advantage.
    Scientific novelty.
    Complete standalone artifact accounting.

All of these remain separate subsequent research tasks.

No legacy ARK, ApexTrace, timemap, or corpus-fitting work is
authorized by this patch.
