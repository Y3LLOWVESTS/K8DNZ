set -euo pipefail

export LC_ALL=C
export RUST_TEST_THREADS=1

unset UPDATE_GOLDENS

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

export CARGO_TARGET_DIR="$repo/target"

m81="$repo/artifacts/logs/m8.1/run.1DE9uh"
m82a="$repo/artifacts/logs/m8.2a/run.NsXV8w"
m82b="$repo/artifacts/logs/m8.2b/run.d7TED6"
m82c="$repo/artifacts/logs/m8.2c/run.o53jwn"

root="$repo/artifacts/logs/m8.3a"

mkdir -p "$root"

run=$(mktemp -d "$root/run.XXXXXX")

mkdir -p "$run/tmp"

export TMPDIR="$run/tmp"

printf 'M83_RUN_DIRECTORY=%s\n' "$run"

verify_protected() {
    grep -Fxq 'M8_ACCEPTANCE=PASS' \
        "$m81/acceptance.txt" || return 1

    grep -Fxq 'M82A_ACCEPTANCE=PASS' \
        "$m82a/acceptance.txt" || return 1

    grep -Fxq 'M82B_ACCEPTANCE=PASS' \
        "$m82b/acceptance.txt" || return 1

    grep -Fxq 'M82C_ACCEPTANCE=PASS' \
        "$m82c/acceptance.txt" || return 1

    shasum -a 256 -c \
        "$m81/m8-source-sha256.txt" || return 1

    shasum -a 256 -c \
        "$m82a/m82a-source-sha256.txt" || return 1

    shasum -a 256 -c \
        "$m82b/m82b-source-sha256.txt" || return 1

    shasum -a 256 -c \
        "$m82c/m82c-source-sha256.txt" || return 1

    local parent

    for parent in "$m81" "$m82a" "$m82b" "$m82c"; do
        (
            cd "$parent"
            shasum -a 256 -c evidence-sha256.txt
        ) || return 1
    done

    shasum -a 256 -c \
        docs/vision-evidence-m7g/protected-source-hashes.txt \
        || return 1

    shasum -a 256 -c \
        docs/vision-evidence-m7h/specification-sha256.txt \
        || return 1

    (
        cd docs/vision-evidence-m7g
        shasum -a 256 -c evidence-sha256.txt
    ) || return 1

    (
        cd docs/vision-evidence-m7j/m7j4
        shasum -a 256 -c evidence-sha256.txt
    ) || return 1

    cmp \
        docs/vision-evidence-m7i/consolidation/vision_wave_b_observation_schedules.rs \
        crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs \
        || return 1
}

capture() {
    local logfile=$1
    shift

    if "$@" > "$logfile" 2>&1; then
        printf 'PASS: %s\n' "$(basename "$logfile")"
    else
        printf 'FAIL: %s\n' "$logfile" >&2
        tail -n 100 "$logfile" >&2
        return 1
    fi
}

printf '\nM8.3a PROTECTED SOURCE PREFLIGHT\n'

capture "$run/preflight.txt" verify_protected

rustc --version > "$run/rust-version.txt"
cargo --version > "$run/cargo-version.txt"

shasum -a 256 \
    docs/vision-m8.3a.md \
    docs/vision-evidence-m8/m8.3a/joint_union.rs \
    crates/k8dnz-core/tests/vision_m8_joint_union.rs \
    scripts/verify_m8_joint_union.sh \
    > "$run/m83a-source-sha256.txt"

printf '\nM8.3a EXACT UNION TESTS\n'

capture "$run/joint-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_joint_union \
    -- --nocapture --test-threads=1

grep -Fq '5 passed; 0 failed; 0 ignored' \
    "$run/joint-tests.txt"

for gate in \
    M83_REDUCED_DOMAINS=1593 \
    M83_REDUCED_TARGETS=9021 \
    M83_REDUCED_ORACLE=PASS \
    M83_HIGHER_ORDER_OVERLAP=PASS \
    M83_CANONICAL_ALIASES=PASS \
    M83_BOUNDARY_CONTROLS=PASS \
    M83_PRODUCTION_CONFIGURATIONS=8 \
    M83_PRODUCTION_ROWS=72 \
    M83_PRODUCTION_MATRIX=PASS
do
    grep -Fxq "$gate" "$run/joint-tests.txt"
done

grep '^M83_.*=' "$run/joint-tests.txt" \
    | sort \
    > "$run/test-summary.txt"

grep -E '^M83_(HEADER|ROW),' "$run/joint-tests.txt" \
    | sed -E 's/^M83_(HEADER|ROW),//' \
    > "$run/joint-matrix.csv"

test "$(grep -c '^M83_ROW,' "$run/joint-tests.txt")" -eq 72

printf '\nM8.3a MATRIX REPRODUCTION\n'

capture "$run/matrix-reproduction.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_joint_union \
    production_matrix \
    -- --nocapture --test-threads=1

grep -E '^M83_(HEADER|ROW),' "$run/matrix-reproduction.txt" \
    | sed -E 's/^M83_(HEADER|ROW),//' \
    > "$run/joint-matrix-reproduced.csv"

cmp \
    "$run/joint-matrix.csv" \
    "$run/joint-matrix-reproduced.csv"

awk -F, '
NR > 1 {
    rows++
    if (NF != 17) bad++
    if ($6 < $7 || $7 < $8) bad++
    if ($6 - $7 != $10) bad++
    if ($7 - $8 != $11) bad++
    if ($13 < $14 || $14 < $15 || $15 < $16) bad++
    if (int(($16 + 7) / 8) != $17) bad++

    if ($11 > 0) cross_seed_rows++
    if ($10 > 0) within_seed_rows++
    if ($12 > 0) equivalent_rows++
    if ($16 < $15) savings_rows++
}
END {
    printf "M83_MATRIX_ROWS=%d\n", rows
    printf "M83_MATRIX_INVALID_ROWS=%d\n", bad
    printf "M83_CROSS_SEED_COLLISION_ROWS=%d\n", cross_seed_rows
    printf "M83_WITHIN_SEED_COLLISION_ROWS=%d\n", within_seed_rows
    printf "M83_SEED_EQUIVALENCE_ROWS=%d\n", equivalent_rows
    printf "M83_JOINT_BIT_SAVINGS_ROWS=%d\n", savings_rows

    if (rows != 72 || bad != 0)
        exit 1
}
' "$run/joint-matrix.csv" \
    | tee "$run/matrix-summary.txt"

printf '\nM8.3a ORIGINAL REFERENCE STREAM\n'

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

actual=$(shasum -a 256 "$run/reference-first16.bin" \
    | awk '{print $1}')

test "$(wc -c < "$run/reference-first16.bin")" -eq 96
test "$actual" = "$expected"

cmp \
    "$run/reference-first16.bin" \
    "$m82c/reference-first16.bin"

cmp \
    "$run/reference-first16.bin" \
    docs/vision-evidence-m7g/reference-first16.bin

printf 'M83_REFERENCE_STREAM=PASS\n'

printf '\nM8.3a SERIAL WORKSPACE REGRESSION\n'

capture "$run/workspace-regression.txt" \
    cargo test --frozen --workspace -- --test-threads=1

awk '
/^test result:/ {
    passed += $4
    failed += $6
    ignored += $8
    groups++
}
END {
    printf "M83_WORKSPACE_PASSED=%d\n", passed
    printf "M83_WORKSPACE_FAILED=%d\n", failed
    printf "M83_WORKSPACE_IGNORED=%d\n", ignored

    if (groups == 0 || passed != 446 || failed != 0 || ignored != 1)
        exit 1
}
' "$run/workspace-regression.txt" \
    | tee "$run/workspace-summary.txt"

printf '\nM8.3a PROTECTED SOURCE POSTFLIGHT\n'

capture "$run/postflight.txt" verify_protected

shasum -a 256 -c "$run/m83a-source-sha256.txt"

(
    cd "$run"

    shasum -a 256 \
        joint-matrix.csv \
        joint-matrix-reproduced.csv \
        joint-tests.txt \
        test-summary.txt \
        matrix-summary.txt \
        reference-first16.bin \
        workspace-summary.txt \
        preflight.txt \
        postflight.txt \
        rust-version.txt \
        cargo-version.txt \
        > evidence-sha256.txt

    shasum -a 256 -c evidence-sha256.txt
)

{
    printf 'MILESTONE=M8.3a\n'
    printf 'SPECIFICATION=vision-m8-joint-union-oracle-v1\n'

    cat "$run/test-summary.txt"
    cat "$run/matrix-summary.txt"
    cat "$run/workspace-summary.txt"

    printf 'M83_MATRIX_REPRODUCTION=PASS\n'
    printf 'M83_REFERENCE_STREAM_SHA256=%s\n' "$actual"
    printf 'M83_REFERENCE_STREAM=PASS\n'
    printf 'M83_PARENT_SOURCE_INTEGRITY=PASS\n'
    printf 'M83_PROTECTED_SOURCE_INTEGRITY=PASS\n'
    printf 'M83_WORKSPACE_EXECUTION=SERIAL\n'
    printf 'M83_WORKSPACE_REGRESSION=PASS\n'
    printf 'M83_FULL_SEED_SPACE=NOT_ESTABLISHED\n'
    printf 'M83_INDEPENDENT_DATA_ADVANTAGE=NOT_ESTABLISHED\n'
    printf 'M83A_ACCEPTANCE=PASS\n'
} | tee "$run/acceptance.txt"

printf '\nM83A_EVIDENCE_DIRECTORY=%s\n' "$run"
printf '\nM8.3a VERIFICATION COMPLETE\n'
