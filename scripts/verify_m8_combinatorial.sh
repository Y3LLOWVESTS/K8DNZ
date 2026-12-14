set -euo pipefail

export LC_ALL=C

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

unset UPDATE_GOLDENS

export CARGO_TARGET_DIR="$repo/target"

parent="$repo/artifacts/logs/m8.1/run.1DE9uh"

root="$repo/artifacts/logs/m8.2a"

mkdir -p "$root"

run=$(mktemp -d "$root/run.XXXXXX")

mkdir -p "$run/tmp"

export TMPDIR="$run/tmp"

printf 'M82A_RUN_DIRECTORY=%s\n' "$run"

verify_protected() {
    grep -Fxq 'M8_ACCEPTANCE=PASS' "$parent/acceptance.txt"

    grep -Fxq 'M8_MATRIX_COLLISION_ROWS=0' \
        "$parent/acceptance.txt"

    grep -Fxq 'M8_MATRIX_ROWS=2088' \
        "$parent/acceptance.txt"

    shasum -a 256 -c "$parent/m8-source-sha256.txt"

    (
        cd "$parent"
        shasum -a 256 -c evidence-sha256.txt
    )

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

capture() {
    log_file=$1
    shift

    if "$@" > "$log_file" 2>&1; then
        printf 'PASS: %s\n' "$(basename "$log_file")"
    else
        printf 'FAIL: %s\n' "$log_file" >&2
        tail -n 100 "$log_file" >&2
        return 1
    fi
}

printf '\nM8.2a PROTECTED SOURCE PREFLIGHT\n'

capture "$run/preflight.txt" verify_protected

rustc --version > "$run/rust-version.txt"
cargo --version > "$run/cargo-version.txt"

shasum -a 256 \
    docs/vision-m8.2a.md \
    docs/vision-evidence-m8/m8.2a/combinatorial.rs \
    crates/k8dnz-core/tests/vision_m8_combinatorial.rs \
    scripts/verify_m8_combinatorial.sh \
    > "$run/m82a-source-sha256.txt"

printf '\nM8.2a EXACT RANK AND UNRANK TESTS\n'

capture "$run/combinatorial-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_combinatorial \
    -- --nocapture --test-threads=1

grep -Fq '4 passed; 0 failed' \
    "$run/combinatorial-tests.txt"

for gate in \
    M82A_KNOWN_VECTORS=PASS \
    M82A_COLLISION_CONTROL=PASS \
    M82A_EXHAUSTIVE_SCHEDULES=131071 \
    M82A_EXHAUSTIVE_CAPACITIES=153 \
    M82A_EXHAUSTIVE_ORACLE=PASS \
    M82A_MAX_HORIZON=128 \
    M82A_CENTRAL_SELECTOR_BITS=125 \
    M82A_LARGE_CAPACITY_CHECKS=129 \
    M82A_BOUNDARIES=PASS \
    M82A_CONFIGURATIONS=72 \
    M82A_MATRIX_ROWS=2088 \
    M82A_RECONSTRUCTION_CHECKS=2088 \
    M82A_PRODUCTION_MATRIX=PASS
do
    grep -Fxq "$gate" "$run/combinatorial-tests.txt"
done

grep '^M82A_' "$run/combinatorial-tests.txt" \
    | grep -v '^M82A_ROW,' \
    | grep -v '^M82A_HEADER,' \
    | LC_ALL=C sort

sed -n \
    -e 's/^M82A_HEADER,//p' \
    -e 's/^M82A_ROW,//p' \
    "$run/combinatorial-tests.txt" \
    > "$run/combinatorial-matrix.csv"

test "$(wc -l < "$run/combinatorial-matrix.csv")" -eq 2089

printf '\nM8.2a ACCEPTED PARENT MATRIX COMPARISON\n'

cut -d, -f1-5,8-11 \
    "$parent/addressability-matrix.csv" \
    > "$run/parent-matrix-projection.csv"

cmp \
    "$run/parent-matrix-projection.csv" \
    "$run/combinatorial-matrix.csv"

printf 'M82A_PARENT_MATRIX_COMPARISON=PASS\n'

printf '\nM8.2a DETERMINISTIC REPRODUCTION\n'

capture "$run/reproduction-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_combinatorial \
    production_matrix \
    -- --exact --nocapture --test-threads=1

sed -n \
    -e 's/^M82A_HEADER,//p' \
    -e 's/^M82A_ROW,//p' \
    "$run/reproduction-tests.txt" \
    > "$run/combinatorial-matrix-reproduced.csv"

cmp \
    "$run/combinatorial-matrix.csv" \
    "$run/combinatorial-matrix-reproduced.csv"

printf 'M82A_MATRIX_REPRODUCTION=PASS\n'

printf '\nM8.2a ORIGINAL REFERENCE STREAM\n'

capture "$run/reference-build.txt" \
    cargo build --frozen \
    -p k8dnz-cli \
    --bin vision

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

printf 'M82A_REFERENCE_STREAM=PASS\n'

printf '\nM8.2a FULL WORKSPACE REGRESSION\n'

capture "$run/workspace-regression.txt" \
    cargo test --frozen --workspace

awk '
/^test result:/ {
    passed += $4
    failed += $6
    ignored += $8
    groups++
}
END {
    printf "M82A_WORKSPACE_PASSED=%d\n", passed
    printf "M82A_WORKSPACE_FAILED=%d\n", failed
    printf "M82A_WORKSPACE_IGNORED=%d\n", ignored

    if (groups == 0 || passed != 431 || failed != 0 || ignored != 1)
        exit 1
}
' "$run/workspace-regression.txt" \
    | tee "$run/workspace-summary.txt"

printf '\nM8.2a PROTECTED SOURCE POSTFLIGHT\n'

capture "$run/postflight.txt" verify_protected

shasum -a 256 -c "$run/m82a-source-sha256.txt"

(
    cd "$run"

    shasum -a 256 \
        combinatorial-matrix.csv \
        combinatorial-matrix-reproduced.csv \
        parent-matrix-projection.csv \
        reference-first16.bin \
        workspace-summary.txt \
        > evidence-sha256.txt
)

{
    printf 'MILESTONE=M8.2a\n'
    printf 'SPECIFICATION=vision-m8-colex-v1\n'

    grep '^M82A_' "$run/combinatorial-tests.txt" \
        | grep -v '^M82A_ROW,' \
        | grep -v '^M82A_HEADER,' \
        | LC_ALL=C sort

    cat "$run/workspace-summary.txt"

    printf 'M82A_PARENT_MATRIX_COMPARISON=PASS\n'
    printf 'M82A_MATRIX_REPRODUCTION=PASS\n'
    printf 'M82A_REFERENCE_STREAM_SHA256=%s\n' "$actual"
    printf 'M82A_REFERENCE_STREAM=PASS\n'
    printf 'M82A_PARENT_SOURCE_INTEGRITY=PASS\n'
    printf 'M82A_PROTECTED_SOURCE_INTEGRITY=PASS\n'
    printf 'M82A_WORKSPACE_REGRESSION=PASS\n'
    printf 'M82A_SCHEDULE_RANK_UNRANK=PASS\n'
    printf 'M82A_GENERALIZED_OUTPUT_RANK=DEFERRED\n'
    printf 'M82A_BINARY_PACKING=DEFERRED\n'
    printf 'M82A_INDEPENDENT_DATA_ADVANTAGE=NOT_ESTABLISHED\n'
    printf 'M82A_ACCEPTANCE=PASS\n'
} | tee "$run/acceptance.txt"

printf '\nM82A_EVIDENCE_DIRECTORY=%s\n' "$run"

printf '\nM8.2a VERIFICATION COMPLETE\n'
