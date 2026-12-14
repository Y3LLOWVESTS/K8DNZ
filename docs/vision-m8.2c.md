K8DNZ — M8.2c Canonical Binary Selectors
========================================

Specification: vision-m8-selector-be-v1

Parents:
    vision-m8-v1
    vision-m8-colex-v1
    vision-m8-output-lex-v1

Status: implementation pending verification

1. Purpose

Convert verified integer ranks into canonical binary
payloads and independently reconstruct reachable outputs.

Preserve all previous mechanical and mathematical code.

2. Domain

The shared context consists of:

    Recipe identifier
    Field identifier
    Unsigned 32-bit seed
    Emission horizon H
    Selection length m
    Ranking method and version

Require 0 <= m <= H <= 128 for Cadence contexts.

The selector itself accepts any positive capacity
representable by u128.

3. Binary representation

For capacity D:

    D = 0: no valid representation
    D = 1: zero bits and zero bytes
    D > 1: bit width of D-1

The byte length is ceil(bit_width/8).

Represent the rank as an unsigned big-endian integer
using exactly this byte length.

Unused high bits in the first byte must be zero.

Reject ranks greater than or equal to D.

Reject incorrect lengths, extra bytes, truncated bytes,
nonzero padding, and empty domains.

There is exactly one canonical encoding for each valid rank.

No floating-point operations are necessary.

4. Ranking methods

Colex mode indexes all increasing schedules.

For target-based encoding, choose the earliest valid
schedule and encode its combinatorial rank.

Lex mode indexes distinct reachable outputs.

Its decoded schedule is the earliest valid schedule
returned by the M8.2b output index.

The modes are not interchangeable.

The generic selector does not carry a mode identifier.

5. Decoding

Regenerate the source context using existing authorized
Cadence emission records.

Derive the appropriate capacity independently.

Validate the binary selector.

Unrank the selector and recover its emission schedule.

Sample the selected authorized landing events.

Return the exact ordered RGB bytes.

The decoder receives no original target, original schedule,
or serialized dictionary.

6. Evidence scope

The separate experimental executable demonstrates encoding
and decoding in different processes.

Payload files are measured directly.

Context arguments remain externally supplied.

These payload sizes are not complete standalone artifact
sizes and do not establish arbitrary-data compression.

7. Verification

Exhaustively inspect all one-byte encodings for capacities
2 through 256, together with the zero-byte singleton.

Test all integer widths from 1 through 128.

Exhaustively test all binary source streams of lengths
zero through eight and every increasing schedule.

Verify all distinct outputs in those domains.

Compare both ranking modes across all 2088 accepted
production matrix rows.

Reproduce parent rank and capacity columns exactly.

Reproduce the binary matrix byte for byte.

Perform separate-process file round trips with the
original input absent from the decoder working directory.

Verify zero-byte selectors and malformed binary rejection.

Preserve accepted source and evidence hashes.

Run the original reference stream verification.

Run the complete workspace regression serially.

8. Deferred work

Joint seed-time addressability.
Independent-data experiments.
Self-describing standalone artifacts.
Complete context and metadata accounting.
Integrity and authentication formats.
Scientific novelty assessment.

This patch does not alter the original physical mechanism
or authorize legacy subsystem changes.
