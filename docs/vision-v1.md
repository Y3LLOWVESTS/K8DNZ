# K8DNZ — Fixed Frustum V1

## Purpose

A deterministic reconstruction of the Cadence mechanism using fixed geometry, integer turns, simultaneous contact, synchronized ascent and ordered RGB emission.

This implementation is experimental and independent of the legacy Cadence engine.

Model identifier: `fixed-v1`.

## Reference parameters

| Parameter | Value |
|---|---|
| Full turn | 2^32 integer units |
| Base radius | 128 |
| Top radius | 256 |
| Height | 640 |
| A velocity | +5/256 turns per tick |
| C velocity | -7/256 turns per tick |
| Lockstep velocity | +3/256 turns per tick |
| Climb duration | 128 ticks |
| Alignment tolerance | 0 |
| Reference cycle duration | 256 ticks |
| Color-field period | 4096 ticks |

The geometry, velocities, field formula and cycle reset are provisional modeling choices pending visual confirmation.

## Usage

Generate the first color pair:

`cargo run -q -p k8dnz-cli --bin vision`

Generate multiple color pairs:

`cargo run -q -p k8dnz-cli --bin vision -- --pairs 16`

Change the seed:

`cargo run -q -p k8dnz-cli --bin vision -- --seed 2147483648`

Inspect the complete trajectory:

`cargo run -q -p k8dnz-cli --bin vision -- --pairs 1 --trace`

Generate a binary stream:

`cargo run -q -p k8dnz-cli --bin vision -- --pairs 16 --raw > pairs.bin`

## Output contract

Standard output contains either human-readable color pairs or raw binary data.

Each raw pair contains exactly six bytes:

A.red, A.green, A.blue, C.red, C.green, C.blue.

Standard error contains optional tick records and the completion summary.

Only emission events authorize output. Snapshots are observational and must not be treated as additional emissions.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Requested pair count completed, or help displayed |
| 1 | I/O or internal error |
| 2 | Invalid argument or recipe |
| 3 | Tick budget exhausted |
| 4 | Terminal upper-rim miss |

A failed invocation may contain earlier complete emissions or, in the case of an I/O failure, partial output. Treat output from any nonzero exit as incomplete.

## Reference vector

Seed: 0

First emission tick: 256

First pair: 00A0FF FF5F00

Sixteen emissions: 96 bytes.

Reference SHA-256:

`e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6`

The sixteenth pair occurs at tick 4096. The seventeenth pair repeats the first.

## Verification

- `cargo test -p k8dnz-core --lib vision`
- `cargo test -p k8dnz-core --test vision_cycle`
- `cargo test -p k8dnz-cli --bin vision`
- `cargo test -p k8dnz-cli --test vision_cli`

## Constraints

No floating-point calculations, trigonometry, wall-clock dependence, external data files or additional dependencies are required by the new mechanism.

The current color field produces complementary colors at opposite surface locations. The reference recipe generates 16 distinct ordered pairs before repeating.

These are calibration properties, not evidence of compression performance.

Compression research, ARK, ApexTrace and timemap experiments remain outside the scope of this implementation.