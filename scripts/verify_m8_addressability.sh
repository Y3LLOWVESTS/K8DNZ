set -euo pipefail

export LC_ALL=C

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

unset UPDATE_GOLDENS

export CARGO_TARGET_DIR="$repo/target"

root="$repo/artifacts/logs/m8.1"

mkdir -p "$root"

run=$(mktemp -d "$root/run.XXXXXX")

mkdir -p "$run/tmp"

export TMPDIR="$run/tmp"

printf 'M8_RUN_DIRECTORY=%s\n' "$run"

verify_protected() {
    shasum -a 256 -c \
        docs/vision-evidence-m7g/protected-source-hashes.txt

    shasum -a 256 -c \
        docs/vision-evidence-m7h/specification-sha256.txt

    (
        cd docs/vision-evidence-m7g
        shasum -a 256 -c evidence-sha256.txt
    )

    (
        cd docs/vision-evidence-m7j/m7j4
        shasum -a 256 -c evidence-sha256.txt
    )

    cmp \
        docs/vision-evidence-m7i/consolidation/vision_wave_b_observation_schedules.rs \
        crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs
}

printf '\nM8 SOURCE PREFLIGHT\n\n'

verify_protected 2>&1 | tee "$run/preflight.txt"

rustc --version | tee "$run/rust-version.txt"

cargo --version | tee "$run/cargo-version.txt"

printf '\nM8 EXACT ADDRESSABILITY TESTS\n\n'

cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_addressability \
    -- --nocapture --test-threads=1 \
    2>&1 | tee "$run/addressability-tests.txt"

grep -Fq '6 passed; 0 failed' \
    "$run/addressability-tests.txt"

for gate in \
    M8_SYNTHETIC_COUNTS=PASS \
    M8_EXHAUSTIVE_SOURCE_STREAMS=511 \
    M8_EXHAUSTIVE_COUNT_CHECKS=4608 \
    M8_EXHAUSTIVE_TARGET_CHECKS=349013 \
    M8_EXHAUSTIVE_ORACLE=PASS \
    M8_BOUNDARY_CHECKS=PASS \
    M8_PERIODIC_TARGETS=27 \
    M8_PERIODIC_ADDRESSABILITY=PASS \
    M8_PRODUCTION_ORACLE_CONFIGURATIONS=72 \
    M8_PRODUCTION_ORACLE_COUNT_CHECKS=648 \
    M8_PRODUCTION_ORACLE=PASS \
    M8_MATRIX_CONFIGURATIONS=72 \
    M8_MATRIX_ROWS=2088 \
    M8_MATRIX_REPLAY_CHECKS=2088 \
    M8_PRODUCTION_MATRIX=PASS
do
    grep -Fxq "$gate" "$run/addressability-tests.txt"
done

sed -n \
    -e 's/^M8_HEADER,//p' \
    -e 's/^M8_ROW,//p' \
    "$run/addressability-tests.txt" \
    > "$run/addressability-matrix.csv"

test "$(wc -l < "$run/addressability-matrix.csv")" -eq 2089

printf '\nM8 DETERMINISTIC MATRIX REPRODUCTION\n\n'

cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_addressability \
    production_matrix \
    -- --exact --nocapture --test-threads=1 \
    2>&1 | tee "$run/matrix-reproduction.txt"

sed -n \
    -e 's/^M8_HEADER,//p' \
    -e 's/^M8_ROW,//p' \
    "$run/matrix-reproduction.txt" \
    > "$run/addressability-matrix-reproduced.csv"

cmp \
    "$run/addressability-matrix.csv" \
    "$run/addressability-matrix-reproduced.csv"

printf '\nM8 REFERENCE STREAM VERIFICATION\n\n'

cargo build --frozen \
    -p k8dnz-cli \
    --bin vision \
    2>&1 | tee "$run/reference-build.txt"

mkdir -p "$run/reference-cwd"

(
    cd "$run/reference-cwd"

    "$CARGO_TARGET_DIR/debug/vision" \
        --pairs 16 \
        --max-ticks 4096 \
        --seed 0 \
        --raw \
        > "$run/reference-first16.bin" \
        2> "$run/reference-run.txt"
)

expected=e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6

actual=$(shasum -a 256 "$run/reference-first16.bin" | awk '{print $1}')

test "$(wc -c < "$run/reference-first16.bin")" -eq 96

test "$actual" = "$expected"

cmp \
    "$run/reference-first16.bin" \
    docs/vision-evidence-m7g/reference-first16.bin

printf '\nM8 FULL WORKSPACE REGRESSION\n\n'

cargo test --frozen --workspace \
    2>&1 | tee "$run/workspace-regression.txt"

printf '\nM8 SOURCE POSTFLIGHT\n\n'

verify_protected 2>&1 | tee "$run/postflight.txt"

(
    cd "$run"

    shasum -a 256 \
        addressability-matrix.csv \
        addressability-matrix-reproduced.csv \
        reference-first16.bin \
        > evidence-sha256.txt
)

shasum -a 256 \
    docs/vision-m8-research-plan.md \
    docs/vision-evidence-m8/m8.1/addressability.rs \
    crates/k8dnz-core/tests/vision_m8_addressability.rs \
    scripts/verify_m8_addressability.sh \
    > "$run/m8-source-sha256.txt"

{
    printf 'MILESTONE=M8.0-M8.1\n'
    printf 'SPECIFICATION=vision-m8-v1\n'
    printf 'M8_RESEARCH_CONTRACT=INSTALLED\n'

    grep '^M8_' "$run/addressability-tests.txt" \
        | grep -v '^M8_ROW,' \
        | grep -v '^M8_HEADER,' \
        | LC_ALL=C sort

    printf 'M8_MATRIX_REPRODUCTION=PASS\n'
    printf 'M8_REFERENCE_STREAM_SHA256=%s\n' "$actual"
    printf 'M8_REFERENCE_STREAM=PASS\n'
    printf 'M8_PROTECTED_SOURCE_INTEGRITY=PASS\n'
    printf 'M8_WORKSPACE_REGRESSION=PASS\n'
    printf 'M8_RANK_UNRANK=NOT_IMPLEMENTED\n'
    printf 'M8_INDEPENDENT_DATA_ADVANTAGE=NOT_ESTABLISHED\n'
    printf 'M8_ACCEPTANCE=PASS\n'
} | tee "$run/acceptance.txt"

printf '\nM8_EVIDENCE_DIRECTORY=%s\n' "$run"

printf '\nM8 VERIFICATION COMPLETE\n'
