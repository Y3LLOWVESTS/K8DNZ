#!/usr/bin/env bash

set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

export CARGO_TARGET_DIR="$repo/target"
export TMPDIR="$repo/target/m7j5-tmp"

unset UPDATE_GOLDENS

logs="$repo/artifacts/logs/m7j5"
evidence="$repo/docs/vision-evidence-m7j/m7j5"

mkdir -p "$logs" "$evidence" "$TMPDIR"

shasum -a 256 -c \
    docs/vision-evidence-m7g/protected-source-hashes.txt \
    | tee "$logs/source-preflight.txt"

shasum -a 256 -c \
    docs/vision-evidence-m7h/specification-sha256.txt \
    | tee "$logs/m7h-preflight.txt"

(
    cd docs/vision-evidence-m7g
    shasum -a 256 -c evidence-sha256.txt
) | tee "$logs/m7g-preflight.txt"

(
    cd docs/vision-evidence-m7j/m7j4
    shasum -a 256 -c evidence-sha256.txt
) | tee "$logs/m7j4-integrity.txt"

cmp \
    docs/vision-evidence-m7i/consolidation/vision_wave_b_observation_schedules.rs \
    crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs

rustc --version | tee "$logs/rust-version.txt"
cargo --version | tee "$logs/cargo-version.txt"

cargo test --frozen \
    -p k8dnz-core \
    --test vision_wave_b_observation_schedules \
    -- --nocapture \
    2>&1 | tee "$logs/m7i-tests.txt"

cargo test --frozen \
    -p k8dnz-core \
    --test vision_wave_b_frontier \
    -- --nocapture \
    2>&1 | tee "$logs/m7j5-tests.txt"

grep -Fq '5 passed; 0 failed' \
    "$logs/m7i-tests.txt"

grep -Fq '2 passed; 0 failed' \
    "$logs/m7j5-tests.txt"

for gate in \
    M7J5_FRONTIER_METADATA_ROWS=28 \
    M7J5_EXACT_FRONTIER_ROWS=2 \
    M7J5_FRONTIER_METADATA=PASS \
    M7J5_SEED_RECOVERIES=336 \
    M7J5_RGB_PAIR_CHECKS=16608 \
    M7J5_ALIAS_REJECTIONS=336 \
    M7J5_ORDER_DUPLICATE_CHECKS=336 \
    M7J5_API_RECOVERY=PASS
do
    grep -Fxq "$gate" "$logs/m7j5-tests.txt"
done

shasum -a 256 -c \
    docs/vision-evidence-m7g/protected-source-hashes.txt \
    | tee "$logs/source-postflight.txt"

shasum -a 256 -c \
    docs/vision-evidence-m7h/specification-sha256.txt \
    | tee "$logs/m7h-postflight.txt"

(
    cd docs/vision-evidence-m7g
    shasum -a 256 -c evidence-sha256.txt
) | tee "$logs/m7g-postflight.txt"

{
    printf 'MILESTONE=M7j.5\n'
    printf 'M7I_PERMANENT_TEST_INSTALLATION=PASS\n'
    printf 'M7I_INTEGRATION_TESTS=5\n'
    printf 'M7J5_INTEGRATION_TESTS=2\n'

    grep '^M7J5_' "$logs/m7j5-tests.txt" \
        | LC_ALL=C sort

    printf 'M7J5_PROTECTED_SOURCE_INTEGRITY=PASS\n'
    printf 'M7J5_PRIOR_EVIDENCE_INTEGRITY=PASS\n'
    printf 'M7J5_PRODUCTION_SOURCE_CHANGES=0\n'
    printf 'M7J5_COMPLETE=PASS\n'
} > "$evidence/acceptance.txt"

grep '^CERTIFICATE beta=' \
    "$logs/m7j5-tests.txt" \
    | LC_ALL=C sort \
    > "$evidence/api-certificates.txt"

test "$(wc -l < "$evidence/api-certificates.txt")" -eq 28

shasum -a 256 \
    crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs \
    crates/k8dnz-core/tests/vision_wave_b_frontier.rs \
    scripts/verify_m7j_api.sh \
    docs/vision-evidence-m7j/m7j4/certified-schedules.csv \
    docs/vision-evidence-m7j/m7j4/frontier-bounds.csv \
    docs/vision-evidence-m7j/m7j5/acceptance.txt \
    docs/vision-evidence-m7j/m7j5/api-certificates.txt \
    > "$evidence/repository-sha256.txt"

shasum -a 256 -c \
    "$evidence/repository-sha256.txt"

printf '\nM7J5 SUMMARY\n'

cat "$evidence/acceptance.txt"

printf '\nM7J5_EVIDENCE=docs/vision-evidence-m7j/m7j5\n'
printf 'M7J5_LOGS=artifacts/logs/m7j5\n'
