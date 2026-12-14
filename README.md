# K8DNZ / The Cadence Project (Rust)

<p align="center">
  <img src="assets/K8DNZ_ANIMATION.gif" alt="K8DNZ Cadence Algorithm Animation" width="500">
</p>

**Active development · Experimental deterministic codec research**

K8DNZ investigates whether compact mathematical descriptions of timing, geometry and color can reconstruct structured binary data exactly. The current research returns to the original Cadence mechanism: two counter-rotating dots, a fixed frustum, synchronized motion and deterministic color-pair emissions.

**Latest verified result — December 14, 2026: 1,032 bytes → 153 bytes, an 85.174419% reduction in complete experimental packet size, with byte-perfect reconstruction.** The mathematical selectors alone occupy 30 bytes, a 97.093023% reduction under a shared decoder context.

These results apply to native Cadence-generated samples, not arbitrary external files.

## Verified results

| Experiment | Original | Complete packet | Selector only | Complete-packet reduction | Selector-only reduction |
|---|---:|---:|---:|---:|---:|
| M8.3d — 16 color pairs | 96 B | 70 B | 9 B | 27.083333% | 90.625000% |
| M8.3d — 172 color pairs, two blocks | 1,032 B | 153 B | 30 B | **85.174419%** | **97.093023%** |

Both experiments encoded and decoded through separate executable processes and verified every reconstructed byte with `cmp`. The 96-byte experiment also rejected a packet with an altered field identifier. The larger experiment includes both complete packets and a one-byte framing field; its compression ratio is **6.7451:1**.

| Component of the 153-byte representation | Bytes |
|---|---:|
| Explicit context | 90 |
| Integrity digests | 32 |
| Mathematical selectors | 30 |
| Block framing | 1 |
| Total | 153 |

The decoder is not supplied with the original source file. The compatible Cadence implementation is required; its executable size is not included in the packet measurements. Compression reduction is `100 × (original_bytes − stored_bytes) / original_bytes`. Selector-only measurements exclude context, framing and integrity overhead.

## The Cadence mechanism

1. Circles A, B and C have identical circumferences. B is the lower rim of a stationary truncated cone (frustum).
2. During `FREE_ORBIT`, the dots on A and C travel in opposite directions at unequal steady speeds.
3. Simultaneous arrival at the modeled inward contact points on the horizontal centerline authorizes transfer to the frustum.
4. During `LOCKSTEP`, both dots spiral upward together, maintaining equal height and an exact half-turn separation.
5. At a valid upper-rim landing, each dot assumes its local color from the deterministic, time-varying field. The ordered RGB pair is emitted as six bytes.
6. Incorrect timing may produce a different pair or no emission. The geometry remains fixed throughout the cycle.

Core logic uses integer fixed-point turns, deterministic ticks and modular arithmetic. No floating point or π is required; configurable π/tau belongs only to visualization. Identical recipes and seeds reproduce identical trajectories and emissions. Exact timing constants and field formulas are explicit, testable modeling choices.

## Current research direction

The active development branch is `vision/fixed-frustum-v1`. Earlier ARK, ApexTrace, timemap, residual and Genesis-fitting experiments remain preserved but are not the active research path.

The current approach generates authorized color-pair streams, selects increasing emission indices, counts distinct ordered outputs across a finite seed family and uses a reversible mathematical rank to represent each reachable output. The decoder regenerates the streams and inverts the rank without the original target file.

For the fixed recipe, Wave-B β2 field, nine-seed family and 128-emission horizon:

- Exactly `484140640736051727985` distinct ordered 16-pair outputs are addressable.
- The demonstrated 96-byte output has rank `287025560065507305718`, stored in 69 meaningful bits (9 bytes): `0F8F47A2272A1BA8F6`.
- The joint domain is approximately 5.19 times the single-seed domain without increasing the selector byte width in this case.
- Seed overlap experiments distinguish identical ordered prefixes, reordered alphabets, partial overlaps and disjoint alphabets.
- Wave-B2's time-dependent modulation distinguishes probe seeds `00000000` and `80008000` at emission 129 for both established timing recipes and both tested beta values.

The joint automaton's focused mathematical checks, production matrix and matrix reproduction passed. Its full workspace regression was interrupted and external review fixture comparison remains pending; formal M8.3b acceptance is not claimed. Subsequent native binary round trips completed successfully.

## Quick verification: reproduce the 1,032-byte experiment

Use a checkout containing the current fixed-frustum sources, including `crates/k8dnz-core/examples/vision_m8_large_sample.rs`, `crates/k8dnz-core/examples/vision_m8_joint_packet.rs` and their evidence modules. Rust/Cargo and standard macOS/Linux shell tools (`split`, `dd`, `xxd`, `od`, `cmp`, `awk`) are required. The recorded test environment used Rust/Cargo 1.96.1 on an Intel MacBook Pro.

From the repository root, paste the following into a Bash-compatible terminal. It builds only the two examples, generates the deterministic sample, encodes two 516-byte blocks, assembles the framed packet, extracts its blocks for decoding and checks every reconstructed byte. No full regression suite is needed.

```bash
(
set -eu
cargo build -q -p k8dnz-core --example vision_m8_large_sample --example vision_m8_joint_packet

proof=$(mktemp -d)
bin="${CARGO_TARGET_DIR:-target}/debug/examples"
exe="$bin/vision_m8_joint_packet"

"$bin/vision_m8_large_sample" > "$proof/source.bin"
split -b 516 "$proof/source.bin" "$proof/block-"

"$exe" encode "$proof/block-aa" "$proof/a.k8j"
"$exe" encode "$proof/block-ab" "$proof/b.k8j"

first_size=$(wc -c < "$proof/a.k8j" | tr -d '[:space:]')
test "$first_size" -gt 0
test "$first_size" -lt 256
printf '%02x' "$first_size" | xxd -r -p > "$proof/combined.k8j"
cat "$proof/a.k8j" "$proof/b.k8j" >> "$proof/combined.k8j"

first_size=$(od -An -tu1 -N1 "$proof/combined.k8j" | tr -d '[:space:]')
dd if="$proof/combined.k8j" of="$proof/decode-a.k8j" bs=1 skip=1 count="$first_size" 2>/dev/null
dd if="$proof/combined.k8j" of="$proof/decode-b.k8j" bs=1 skip=$((first_size + 1)) 2>/dev/null

"$exe" decode "$proof/decode-a.k8j" "$proof/a.bin"
"$exe" decode "$proof/decode-b.k8j" "$proof/b.bin"
cat "$proof/a.bin" "$proof/b.bin" > "$proof/decoded.bin"
cmp "$proof/source.bin" "$proof/decoded.bin"

source_bytes=$(wc -c < "$proof/source.bin" | tr -d '[:space:]')
compressed_bytes=$(wc -c < "$proof/combined.k8j" | tr -d '[:space:]')
test "$source_bytes" -eq 1032
test "$compressed_bytes" -eq 153

printf '\nEXACT_ROUNDTRIP=PASS\nSOURCE_BYTES=%s\nCOMPRESSED_BYTES=%s\n' "$source_bytes" "$compressed_bytes"
awk -v s="$source_bytes" -v c="$compressed_bytes" 'BEGIN { printf "COMPRESSION=%.6f%%\nCOMPRESSION_RATIO=%.4f:1\n", 100*(s-c)/s, s/c }'
printf 'Proof directory: %s\n' "$proof"
)
```

Expected final results:

```text
EXACT_ROUNDTRIP=PASS
SOURCE_BYTES=1032
COMPRESSED_BYTES=153
COMPRESSION=85.174419%
COMPRESSION_RATIO=6.7451:1
```

Each block encodes to 76 bytes, including a 15-byte selector, 45-byte context and 16-byte integrity digest. The combined file adds one framing byte. The two input blocks use seeds `00000000` and `12345678`, respectively, with 86 selected emissions per block. The temporary directory retains the source, compressed and reconstructed binaries for independent inspection.

The sample is deliberately native and reachable, not a random or external corpus benchmark. The two experiments also differ in emission density, so they do not isolate the effect of size alone. The combined framing is experimental and decoded by the shell procedure, not a dedicated production container decoder.

## Roadmap

- **M8.3 — Native representation:** refine the joint seed/schedule model, context binding and shared-context packet formats while preserving verified behavior.
- **M8.4 — Independent controls:** measure reachability on held-out native samples, external data and appropriate negative controls. Compare conventional encodings and compressors under equal accounting.
- **M8.5 — Complete accounting:** include all required recipe, seed, schedule, framing, correction and integrity bytes; characterize runtime and memory costs. Do not report unreachable inputs as successful compression.
- **Later research:** investigate broader structured inputs and recursive composition only where genuine measured savings exist.

Development prioritizes exact reconstruction, mathematical rigor, deterministic reproducibility and small modular implementations. Use focused tests and concise terminal results rather than unnecessary logging, repeated full regression suites or elaborate verification infrastructure.

## Repository layout

| Path | Purpose |
|---|---|
| `crates/k8dnz-core/src/vision/` | Fixed-frustum dynamics, geometry and deterministic fields |
| `crates/k8dnz-core/src/vision/math/` | Closed-form timing, sequence and inverse calculations |
| `crates/k8dnz-core/examples/` | Reproducible mathematical and binary representation experiments |
| `crates/k8dnz-core/tests/` | Invariants and mathematical verification |
| `crates/k8dnz-cli/` | Simulator and command-line tools |
| `docs/vision-evidence-m8/` | Addressability, ranking, selector and joint automaton research |
| `crates/k8dnz-apextrace/` | Preserved earlier structural experiments |

## Historical research

Earlier work reported a 701-byte artifact for a 4,201-byte Genesis1 probe (about 83.3% reduction), alongside law-program, bridge, timemap and Merkle-style replay experiments. Those results belong to a different experimental architecture and accounting model. They remain historical research, not proof of the current fixed-frustum codec's ability to compress arbitrary text. The older Genesis compression targets are not active milestone gates.

## Research limitations

K8DNZ is an experimental research prototype, not a production-ready or independently security-audited archival format. Compression, decompression, compatibility, integrity, performance and resource use are not guaranteed for every input or configuration. The experimental packet uses a truncated BLAKE3 digest for integrity checking, not authentication. No claim is made of universal lossless compression, unlimited capacity or superiority to established compressors on arbitrary data. Keep independent backups of important data and verify reconstructed output before relying on it.

## License

MIT OR Apache-2.0
