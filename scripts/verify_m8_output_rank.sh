set -euo pipefail

export LC_ALL=C

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

unset UPDATE_GOLDENS

export CARGO_TARGET_DIR="$repo/target"

parent="$repo/artifacts/logs/m8.2a/run.NsXV8w"
grandparent="$repo/artifacts/logs/m8.1/run.1DE9uh"

root="$repo/artifacts/logs/m8.2b"

mkdir -p "$root"

run=$(mktemp -d "$root/run.XXXXXX")

mkdir -p "$run/tmp"

export TMPDIR="$run/tmp"

printf 'M82B_RUN_DIRECTORY=%s\n' "$run"

verify_protected() {
    grep -Fxq 'M82A_ACCEPTANCE=PASS' \
        "$parent/acceptance.txt" || return 1

    grep -Fxq 'M8_ACCEPTANCE=PASS' \
        "$grandparent/acceptance.txt" || return 1

    grep -Fxq 'M8_MATRIX_COLLISION_ROWS=0' \
        "$grandparent/acceptance.txt" || return 1

    shasum -a 256 -c \
        "$parent/m82a-source-sha256.txt" || return 1

    shasum -a 256 -c \
        "$grandparent/m8-source-sha256.txt" || return 1

    (
        cd "$parent" &&
        shasum -a 256 -c evidence-sha256.txt
    ) || return 1

    (
        cd "$grandparent" &&
        shasum -a 256 -c evidence-sha256.txt
    ) || return 1

    shasum -a 256 -c \
        docs/vision-evidence-m7g/protected-source-hashes.txt \
        || return 1

    shasum -a 256 -c \
        docs/vision-evidence-m7h/specification-sha256.txt \
        || return 1

    (
        cd docs/vision-evidence-m7g &&
        shasum -a 256 -c evidence-sha256.txt
    ) || return 1

    (
        cd docs/vision-evidence-m7j/m7j4 &&
        shasum -a 256 -c evidence-sha256.txt
    ) || return 1

    cmp \
        docs/vision-evidence-m7i/consolidation/vision_wave_b_observation_schedules.rs \
        crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs \
        || return 1
}

capture() {
    local log_file=$1
    shift

    if "$@" > "$log_file" 2>&1; then
        printf 'PASS: %s\n' "$(basename "$log_file")"
    else
        printf 'FAIL: %s\n' "$log_file" >&2
        tail -n 100 "$log_file" >&2
        return 1
    fi
}

printf '\nM8.2b PROTECTED SOURCE PREFLIGHT\n'

capture "$run/preflight.txt" verify_protected

rustc --version > "$run/rust-version.txt"
cargo --version > "$run/cargo-version.txt"

shasum -a 256 \
    docs/vision-m8.2b.md \
    docs/vision-evidence-m8/m8.2b/output_rank.rs \
    crates/k8dnz-core/tests/vision_m8_output_rank.rs \
    scripts/verify_m8_output_rank.sh \
    > "$run/m82b-source-sha256.txt"

printf '\nM8.2b EXACT DISTINCT-OUTPUT TESTS\n'

capture "$run/output-rank-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_output_rank \
    -- --nocapture --test-threads=1

grep -Fq '5 passed; 0 failed; 0 ignored' \
    "$run/output-rank-tests.txt"

for gate in \
    M82B_KNOWN_VECTORS=PASS \
    M82B_COLLISION_DEDUPLICATION=PASS \
    M82B_ORDERING_CONTROL=PASS \
    M82B_RGB_COLLISION_CONTROL=PASS \
    M82B_PERIODIC_TARGETS=27 \
    M82B_EXHAUSTIVE_SOURCES=511 \
    M82B_EXHAUSTIVE_COUNTS=4608 \
    M82B_EXHAUSTIVE_TARGETS=349013 \
    M82B_EXHAUSTIVE_ORACLE=PASS \
    M82B_MAX_HORIZON=128 \
    M82B_CENTRAL_SELECTOR_BITS=125 \
    M82B_LARGE_CAPACITY_CHECKS=129 \
    M82B_BOUNDARIES=PASS \
    M82B_PREFIX_CONFIGURATIONS=72 \
    M82B_PREFIX_COUNT_CHECKS=648 \
    M82B_PREFIX_RANK_CHECKS=18432 \
    M82B_PRODUCTION_PREFIX_ORACLE=PASS \
    M82B_CONFIGURATIONS=72 \
    M82B_MATRIX_ROWS=2088 \
    M82B_RECONSTRUCTION_CHECKS=2088 \
    M82B_RANK_PROBES=8424 \
    M82B_MATRIX_COLLISION_ROWS=0 \
    M82B_PRODUCTION_MATRIX=PASS
do
    if ! grep -Fxq "$gate" "$run/output-rank-tests.txt"; then
        printf 'MISSING ACCEPTANCE GATE: %s\n' "$gate" >&2
        exit 1
    fi
done

grep '^M82B_' "$run/output-rank-tests.txt" \
    | grep -v '^M82B_ROW,' \
    | grep -v '^M82B_HEADER,' \
    | LC_ALL=C sort \
    | tee "$run/test-summary.txt"

sed -n \
    -e 's/^M82B_HEADER,//p' \
    -e 's/^M82B_ROW,//p' \
    "$run/output-rank-tests.txt" \
    > "$run/output-rank-matrix.csv"

test "$(wc -l < "$run/output-rank-matrix.csv")" -eq 2089

printf '\nM8.2b PARENT CAPACITY COMPARISON\n'

cut -d, -f1-9 \
    "$run/output-rank-matrix.csv" \
    > "$run/output-rank-projection.csv"

cut -d, -f1-5,8-11 \
    "$grandparent/addressability-matrix.csv" \
    > "$run/m81-projection.csv"

cmp \
    "$run/output-rank-projection.csv" \
    "$parent/combinatorial-matrix.csv"

cmp \
    "$run/output-rank-projection.csv" \
    "$run/m81-projection.csv"

printf 'M82B_M81_CAPACITY_AGREEMENT=PASS\n'
printf 'M82B_M82A_CAPACITY_AGREEMENT=PASS\n'

printf '\nM8.2b SELECTOR WIDTH COMPARISON\n'

awk -F, '
NR > 1 {
    if (NF != 12)
        exit 1

    rows++

    if ($10 > $9)
        exit 1

    if ($10 < $9)
        savings++

    if (("r" $11) != ("r" $12))
        different++
}
END {
    printf "M82B_SELECTOR_SAVINGS_ROWS=%d\n", savings
    printf "M82B_DISTINCT_RANK_ORDER_ROWS=%d\n", different

    if (rows != 2088 || savings != 0 || different == 0)
        exit 1
}
' "$run/output-rank-matrix.csv" \
    | tee "$run/selector-comparison.txt"

reported=$(sed -n \
    's/^M82B_ORDERING_DIFFERENCE_ROWS=//p' \
    "$run/test-summary.txt")

measured=$(sed -n \
    's/^M82B_DISTINCT_RANK_ORDER_ROWS=//p' \
    "$run/selector-comparison.txt")

test "$reported" = "$measured"

printf '\nM8.2b DETERMINISTIC MATRIX REPRODUCTION\n'

capture "$run/reproduction-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_output_rank \
    production_matrix \
    -- --exact --nocapture --test-threads=1

grep -Fq '1 passed; 0 failed' \
    "$run/reproduction-tests.txt"

sed -n \
    -e 's/^M82B_HEADER,//p' \
    -e 's/^M82B_ROW,//p' \
    "$run/reproduction-tests.txt" \
    > "$run/output-rank-matrix-reproduced.csv"

cmp \
    "$run/output-rank-matrix.csv" \
    "$run/output-rank-matrix-reproduced.csv"

printf 'M82B_MATRIX_REPRODUCTION=PASS\n'

printf '\nM8.2b ORIGINAL REFERENCE STREAM\n'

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

cmp \
    "$run/reference-first16.bin" \
    "$parent/reference-first16.bin"

printf 'M82B_REFERENCE_STREAM=PASS\n'

printf '\nM8.2b FULL WORKSPACE REGRESSION\n'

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
    printf "M82B_WORKSPACE_PASSED=%d\n", passed
    printf "M82B_WORKSPACE_FAILED=%d\n", failed
    printf "M82B_WORKSPACE_IGNORED=%d\n", ignored

    if (groups == 0 || passed != 436 || failed != 0 || ignored != 1)
        exit 1
}
' "$run/workspace-regression.txt" \
    | tee "$run/workspace-summary.txt"

printf '\nM8.2b PROTECTED SOURCE POSTFLIGHT\n'

capture "$run/postflight.txt" verify_protected

shasum -a 256 -c "$run/m82b-source-sha256.txt"

(
    cd "$run"

    shasum -a 256 \
        output-rank-matrix.csv \
        output-rank-matrix-reproduced.csv \
        output-rank-projection.csv \
        m81-projection.csv \
        reference-first16.bin \
        test-summary.txt \
        selector-comparison.txt \
        workspace-summary.txt \
        preflight.txt \
        postflight.txt \
        > evidence-sha256.txt

    shasum -a 256 -c evidence-sha256.txt
)

{
    printf 'MILESTONE=M8.2b\n'
    printf 'SPECIFICATION=vision-m8-output-lex-v1\n'

    cat "$run/test-summary.txt"
    cat "$run/selector-comparison.txt"
    cat "$run/workspace-summary.txt"

    printf 'M82B_M81_CAPACITY_AGREEMENT=PASS\n'
    printf 'M82B_M82A_CAPACITY_AGREEMENT=PASS\n'
    printf 'M82B_MATRIX_REPRODUCTION=PASS\n'
    printf 'M82B_REFERENCE_STREAM_SHA256=%s\n' "$actual"
    printf 'M82B_REFERENCE_STREAM=PASS\n'
    printf 'M82B_PARENT_SOURCE_INTEGRITY=PASS\n'
    printf 'M82B_PROTECTED_SOURCE_INTEGRITY=PASS\n'
    printf 'M82B_WORKSPACE_REGRESSION=PASS\n'
    printf 'M82B_GENERALIZED_OUTPUT_RANK=PASS\n'
    printf 'M82B_CANONICAL_SCHEDULE_RECOVERY=PASS\n'
    printf 'M82B_BINARY_PACKING=DEFERRED\n'
    printf 'M82B_INDEPENDENT_DATA_ADVANTAGE=NOT_ESTABLISHED\n'
    printf 'M82B_ACCEPTANCE=PASS\n'
} | tee "$run/acceptance.txt"

printf '\nM82B_EVIDENCE_DIRECTORY=%s\n' "$run"

printf '\nM8.2b VERIFICATION COMPLETE\n'
