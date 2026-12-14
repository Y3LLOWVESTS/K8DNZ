K8DNZ — M8.2b Generalized Distinct-Output Indexing
==================================================

Specification: vision-m8-output-lex-v1
Parent: vision-m8-colex-v1
Status: implementation pending verification

1. Objective
------------

Assign exactly one integer rank to every distinct ordered
output reachable within a fixed finite emission prefix.

Different schedules producing identical outputs must not
receive different output ranks.

Preserve the existing combinatorial schedule index as an
independent comparison baseline.

2. Domain
---------

The source is a deterministic ordered emission stream.

H is the finite source horizon, from zero through 128.

m is the requested output length.

Valid schedules are strictly increasing one-based emission
indices not exceeding H.

The empty output has rank zero and an empty schedule.

If m exceeds H, the distinct-output capacity is zero.

3. Canonical ordering
---------------------

Sort distinct outputs lexicographically by symbol value.

For RGB pairs, the symbol is the six unsigned bytes in
A-then-C order.

The output ordering is not colexicographic schedule order.

An output is represented by its lexicographic rank and its
lexicographically earliest valid emission schedule.

4. Independent suffix recurrence
---------------------------------

Let C(i,k) count distinct length-k outputs reachable after
skipping the first i source symbols.

Let j_i(a) be the one-based earliest occurrence of symbol a
strictly after position i.

Then:

    C(i,0) = 1
    C(H,k) = 0 for k > 0

    C(i,k) = sum over available symbols a:
             C(j_i(a),k-1)

Every reachable nonempty output belongs to exactly one
first-symbol branch.

Using the earliest occurrence of a symbol cannot remove any
reachable continuation available after a later occurrence.

Therefore the branches are disjoint and exhaustive.

The resulting count is independent of the prefix recurrence
implemented in M8.1.

5. Ranking
----------

For each requested symbol, accumulate the capacities of
all smaller available first-symbol branches.

Enter the matching branch and advance to its earliest
occurrence.

Reject the target when the requested branch is absent or
cannot supply a complete continuation.

Return the accumulated rank and canonical schedule.

6. Unranking
------------

Reject ranks outside:

    0 <= rank < C(0,m)

Traverse first-symbol branches in ascending symbol order.

Subtract entire branch capacities until the residual rank
belongs to a branch.

Append that branch's symbol and earliest occurrence.

Continue until m symbols have been recovered.

The residual rank must then be zero.

The decoder receives only the deterministic source context,
output length, and rank.

It receives neither the original target nor its schedule.

7. Arithmetic and resource bounds
---------------------------------

Use checked u128 arithmetic.

Use ordered maps for deterministic earliest-occurrence
construction.

The maximum horizon is 128.

Counts cannot exceed the corresponding binomial capacity.

The largest supported binomial coefficient is C(128,64),
which fits in u128.

The simple implementation uses O(H^2) storage and at most
O(H^3) construction work.

After construction, rank and unrank use at most O(mH)
branch examinations.

No floating-point arithmetic, pi, random state, external
dependencies, corpus, or hidden decoder dictionary is used.

8. Exhaustive verification
--------------------------

Enumerate all binary source streams of lengths zero
through eight.

For each source, enumerate all subsets independently.

Deduplicate their ordered outputs using ordered maps.

Retain the lexicographically earliest schedule for each.

Compare:

    Exact distinct-output counts.
    Lexicographic rank for every reachable output.
    Exact unrank for every reachable output.
    Earliest schedule recovery.
    Replay equality.
    Rejection of unreachable targets.
    Rejection of out-of-range ranks.

Expected source streams: 511
Expected capacity checks: 4608
Expected binary target checks: 349013

9. Additional controls
----------------------

Known repeated-symbol stream ABAB:

    rank 0 -> AA -> indices 1,3
    rank 1 -> AB -> indices 1,2
    rank 2 -> BA -> indices 2,3
    rank 3 -> BB -> indices 2,4

There are six schedules but four distinct outputs.

Verify ordering differences against colexicographic
schedule ranking using a unique-symbol source.

Verify a reduced periodic source containing every
three-symbol target over a three-symbol alphabet.

Verify empty, singleton, oversized, maximum-capacity,
all-identical, unreachable, and invalid-rank boundaries.

10. Production verification
---------------------------

Reuse the accepted M8.1 and M8.2a matrix.

    72 configurations
    2088 matrix rows

Exhaustively verify every reachable output for the
eight-emission production prefixes.

Expected prefix capacity checks: 648
Expected prefix rank/unrank checks: 18432

For every production matrix row:

    Verify the exact distinct-output capacity.
    Verify agreement with M8.1 and M8.2a.
    Rank an independently supplied target.
    Recover the canonical schedule.
    Recover the target using a freshly generated source
    context and the integer rank.
    Probe first, midpoint, last, and adjacent ranks.
    Compare recovered pairs with authorized landing samples.
    Reject the first inadmissible rank.

Expected primary reconstruction checks: 2088
Expected additional rank probes: 8424

11. Interpretation
------------------

Schedule capacity and output capacity are different quantities.

When the source prefix contains only distinct symbols,
every increasing schedule has a distinct ordered output.

The colexicographic and lexicographic ranks can differ even
when their capacities are identical.

When repeated symbols exist, output indexing removes
duplicate schedule representations.

Any resulting reduction is relative to the schedule
representation, not proof of independent-data compression.

12. Preservation
----------------

Verify accepted M8.1 and M8.2a source and evidence hashes.

Revalidate protected M7 source and evidence.

Reproduce the original 96-byte reference stream.

Require the complete workspace regression.

No previously accepted file is modified.

13. Deferred research
---------------------

Packed binary selectors.
Standalone artifact format.
Complete metadata accounting.
Joint seed-time addressability.
Independent-data controls.
Scientific novelty assessment.

No legacy ARK, ApexTrace, timemap, optimization, or corpus
fitting is authorized.
