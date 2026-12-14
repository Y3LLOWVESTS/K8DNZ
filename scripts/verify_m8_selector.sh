set -euo pipefail

export LC_ALL=C
export RUST_TEST_THREADS=1

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

unset UPDATE_GOLDENS

export CARGO_TARGET_DIR="$repo/target"

m81="$repo/artifacts/logs/m8.1/run.1DE9uh"
m82a="$repo/artifacts/logs/m8.2a/run.NsXV8w"
m82b="$repo/artifacts/logs/m8.2b/run.d7TED6"

root="$repo/artifacts/logs/m8.2c"

mkdir -p "$root"

run=$(mktemp -d "$root/run.XXXXXX")

mkdir -p "$run/tmp"

export TMPDIR="$run/tmp"

printf 'M82C_RUN_DIRECTORY=%s\n' "$run"

verify_protected() {
    grep -Fxq 'M8_ACCEPTANCE=PASS' \
        "$m81/acceptance.txt" || return 1

    grep -Fxq 'M82A_ACCEPTANCE=PASS' \
        "$m82a/acceptance.txt" || return 1

    grep -Fxq 'M82B_ACCEPTANCE=PASS' \
        "$m82b/acceptance.txt" || return 1

    shasum -a 256 -c \
        "$m81/m8-source-sha256.txt" || return 1

    shasum -a 256 -c \
        "$m82a/m82a-source-sha256.txt" || return 1

    shasum -a 256 -c \
        "$m82b/m82b-source-sha256.txt" || return 1

    local parent

    for parent in "$m81" "$m82a" "$m82b"; do
        (
            cd "$parent" &&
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

printf '\nM8.2c PROTECTED SOURCE PREFLIGHT\n'

capture "$run/preflight.txt" verify_protected

rustc --version > "$run/rust-version.txt"
cargo --version > "$run/cargo-version.txt"

shasum -a 256 \
    docs/vision-m8.2c.md \
    docs/vision-evidence-m8/m8.2c/selector.rs \
    docs/vision-evidence-m8/m8.2c/context.rs \
    crates/k8dnz-core/tests/vision_m8_selector.rs \
    crates/k8dnz-core/examples/vision_m8_selector.rs \
    scripts/verify_m8_selector.sh \
    > "$run/m82c-source-sha256.txt"

printf '\nM8.2c BINARY SELECTOR TESTS\n'

capture "$run/selector-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_selector \
    -- --nocapture --test-threads=1

grep -Fq '5 passed; 0 failed; 0 ignored' \
    "$run/selector-tests.txt"

for gate in \
    M82C_KNOWN_VECTORS=PASS \
    M82C_MALFORMED_CONTROLS=PASS \
    M82C_EXHAUSTIVE_BYTE_DOMAINS=256 \
    M82C_EXHAUSTIVE_VALID_ENCODINGS=32896 \
    M82C_EXHAUSTIVE_REJECTED_ENCODINGS=32385 \
    M82C_EXHAUSTIVE_BYTE_ORACLE=PASS \
    M82C_INTEGER_WIDTHS=128 \
    M82C_CENTRAL_SELECTOR_BITS=125 \
    M82C_CENTRAL_SELECTOR_BYTES=16 \
    M82C_WIDE_BOUNDARIES=PASS \
    M82C_EXHAUSTIVE_SOURCES=511 \
    M82C_EXHAUSTIVE_SCHEDULE_PAYLOADS=87381 \
    M82C_EXHAUSTIVE_OUTPUT_PAYLOADS=19171 \
    M82C_COLLISION_DOMAINS=3062 \
    M82C_SYNTHETIC_ROUNDTRIPS=PASS \
    M82C_CONFIGURATIONS=72 \
    M82C_MATRIX_ROWS=2088 \
    M82C_PRIMARY_BINARY_ROUNDTRIPS=4176 \
    M82C_ADDITIONAL_BINARY_PROBES=16848 \
    M82C_ZERO_BYTE_ROWS=504 \
    M82C_PRODUCTION_MATRIX=PASS
do
    grep -Fxq "$gate" "$run/selector-tests.txt"
done

grep '^M82C_' "$run/selector-tests.txt" \
    | grep -v '^M82C_ROW,' \
    | grep -v '^M82C_HEADER,' \
    | sort \
    | tee "$run/test-summary.txt"

sed -n \
    -e 's/^M82C_HEADER,//p' \
    -e 's/^M82C_ROW,//p' \
    "$run/selector-tests.txt" \
    > "$run/selector-matrix.csv"

test "$(wc -l < "$run/selector-matrix.csv")" -eq 2089

printf '\nM8.2c EXACT PARENT MATRIX COMPARISON\n'

cut -d, -f1-12 "$run/selector-matrix.csv" \
    > "$run/parent-projection.csv"

cmp \
    "$run/parent-projection.csv" \
    "$m82b/output-rank-matrix.csv"

printf 'M82C_PARENT_MATRIX_AGREEMENT=PASS\n'

awk -F, '
NR > 1 {
    rows++

    if (NF != 16)
        bad++

    if ($13 != int(($9 + 7) / 8))
        bad++

    if ($14 != int(($10 + 7) / 8))
        bad++

    if (length($15) != 2 * $13)
        bad++

    if (length($16) != 2 * $14)
        bad++

    if ($15 ~ /[^0123456789abcdef]/)
        bad++

    if ($16 ~ /[^0123456789abcdef]/)
        bad++

    if ($13 == 0 && $14 == 0)
        zero++

    colex += $13
    lex += $14
}
END {
    printf "M82C_MATRIX_COLEX_PAYLOAD_BYTES_SUM=%d\n", colex
    printf "M82C_MATRIX_LEX_PAYLOAD_BYTES_SUM=%d\n", lex
    printf "M82C_MATRIX_INVALID_LENGTH_ROWS=%d\n", bad

    if (rows != 2088 || bad != 0 || zero != 504 || colex != lex)
        exit 1
}
' "$run/selector-matrix.csv" \
    | tee "$run/payload-summary.txt"

printf '\nM8.2c DETERMINISTIC MATRIX REPRODUCTION\n'

capture "$run/reproduction-tests.txt" \
    cargo test --frozen \
    -p k8dnz-core \
    --test vision_m8_selector \
    production_matrix \
    -- --exact --nocapture --test-threads=1

grep -Fq '1 passed; 0 failed' \
    "$run/reproduction-tests.txt"

sed -n \
    -e 's/^M82C_HEADER,//p' \
    -e 's/^M82C_ROW,//p' \
    "$run/reproduction-tests.txt" \
    > "$run/selector-matrix-reproduced.csv"

cmp \
    "$run/selector-matrix.csv" \
    "$run/selector-matrix-reproduced.csv"

printf 'M82C_MATRIX_REPRODUCTION=PASS\n'

printf '\nM8.2c INDEPENDENT PROCESS RECONSTRUCTION\n'

capture "$run/selector-build.txt" \
    cargo build --frozen \
    -p k8dnz-core \
    --example vision_m8_selector

bin="$CARGO_TARGET_DIR/debug/examples/vision_m8_selector"

test -x "$bin"

mkdir -p "$run/encoder-cwd"
mkdir -p "$run/decoder-cwd"
mkdir -p "$run/process-proof"

proof="$run/process-proof"

schedule=8,16,24,32,40,48,56,64,72,80,88,96,104,112,120,128

(
    cd "$run/encoder-cwd"

    "$bin" sample colex \
        fixed-v1 wave-b-v1-beta2 0 128 16 \
        "$schedule" > original.bin

    test "$(wc -c < original.bin)" -eq 96

    for mode in colex lex; do
        "$bin" encode "$mode" \
            fixed-v1 wave-b-v1-beta2 0 128 16 \
            original.bin > "$mode.selector"

        test "$(wc -c < "$mode.selector")" -eq 9

        cp "$mode.selector" "$run/decoder-cwd/"
    done

    mv original.bin "$proof/expected.bin"
)

(
    cd "$run/decoder-cwd"

    test ! -e original.bin
    test ! -e expected.bin
    test ! -e "$run/encoder-cwd/original.bin"

    for mode in colex lex; do
        "$bin" decode "$mode" \
            fixed-v1 wave-b-v1-beta2 0 128 16 \
            "$mode.selector" > "$proof/$mode.decoded.bin"

        test "$(wc -c < "$proof/$mode.decoded.bin")" -eq 96

        cmp \
            "$proof/expected.bin" \
            "$proof/$mode.decoded.bin"

        cp "$mode.selector" "$proof/"
    done
)

expected_colex=$(awk -F, '
$1=="fixed-v1" &&
$2=="wave-b-v1-beta2" &&
$3=="00000000" &&
$4==128 &&
$5==16 { print $15 }
' "$run/selector-matrix.csv")

expected_lex=$(awk -F, '
$1=="fixed-v1" &&
$2=="wave-b-v1-beta2" &&
$3=="00000000" &&
$4==128 &&
$5==16 { print $16 }
' "$run/selector-matrix.csv")

actual_colex=$(od -An -v -tx1 "$proof/colex.selector" \
    | tr -d '[:space:]')

actual_lex=$(od -An -v -tx1 "$proof/lex.selector" \
    | tr -d '[:space:]')

test -n "$expected_colex"
test -n "$expected_lex"
test "$actual_colex" = "$expected_colex"
test "$actual_lex" = "$expected_lex"

printf 'M82C_COLEX_SELECTOR_HEX=%s\n' "$actual_colex"
printf 'M82C_LEX_SELECTOR_HEX=%s\n' "$actual_lex"
printf 'M82C_PROCESS_PAYLOAD_BYTES=9\n'
printf 'M82C_PROCESS_RECONSTRUCTED_BYTES=96\n'
printf 'M82C_INDEPENDENT_PROCESS_REPLAY=PASS\n'

printf '\nM8.2c ZERO-BYTE PROCESS SELECTORS\n'

(
    cd "$run/encoder-cwd"

    "$bin" sample lex \
        fixed-v1 wave-b-v1-beta2 0 8 8 \
        1,2,3,4,5,6,7,8 > singleton.bin

    test "$(wc -c < singleton.bin)" -eq 48

    for mode in colex lex; do
        "$bin" encode "$mode" \
            fixed-v1 wave-b-v1-beta2 0 8 8 \
            singleton.bin > "$mode.zero.selector"

        test ! -s "$mode.zero.selector"

        cp "$mode.zero.selector" "$run/decoder-cwd/"
    done

    mv singleton.bin "$proof/singleton.expected.bin"
)

(
    cd "$run/decoder-cwd"

    test ! -e "$run/encoder-cwd/singleton.bin"

    for mode in colex lex; do
        "$bin" decode "$mode" \
            fixed-v1 wave-b-v1-beta2 0 8 8 \
            "$mode.zero.selector" \
            > "$proof/$mode.singleton.decoded.bin"

        cmp \
            "$proof/singleton.expected.bin" \
            "$proof/$mode.singleton.decoded.bin"

        cp "$mode.zero.selector" "$proof/"
    done
)

printf 'M82C_SINGLETON_PAYLOAD_BYTES=0\n'
printf 'M82C_SINGLETON_RECONSTRUCTED_BYTES=48\n'
printf 'M82C_SINGLETON_PROCESS_REPLAY=PASS\n'

printf '\nM8.2c MALFORMED FILE REJECTION\n'

(
    cd "$run/decoder-cwd"

    head -c 8 colex.selector > truncated.selector

    cp colex.selector extended.selector
    printf '\000' >> extended.selector

    printf '\200\000\000\000\000\000\000\000\000' \
        > padding.selector

    printf '\007\377\377\377\377\377\377\377\377' \
        > range.selector

    for mode in colex lex; do
        for invalid in truncated extended padding range; do
            status_code=0

            "$bin" decode "$mode" \
                fixed-v1 wave-b-v1-beta2 0 128 16 \
                "$invalid.selector" \
                > "$proof/$mode.$invalid.stdout" \
                2> "$proof/$mode.$invalid.stderr" \
                || status_code=$?

            test "$status_code" -eq 2
            test ! -s "$proof/$mode.$invalid.stdout"
            test -s "$proof/$mode.$invalid.stderr"
        done
    done
)

for mode in colex lex; do
    grep -Fq 'InvalidLength' "$proof/$mode.truncated.stderr"
    grep -Fq 'InvalidLength' "$proof/$mode.extended.stderr"
    grep -Fq 'NonzeroPadding' "$proof/$mode.padding.stderr"
    grep -Fq 'RankOutOfRange' "$proof/$mode.range.stderr"
done

printf 'M82C_MALFORMED_PROCESS_REJECTIONS=8\n'
printf 'M82C_MALFORMED_PROCESS_CONTROLS=PASS\n'

{
    printf 'M82C_COLEX_SELECTOR_HEX=%s\n' "$actual_colex"
    printf 'M82C_LEX_SELECTOR_HEX=%s\n' "$actual_lex"
    printf 'M82C_PROCESS_PAYLOAD_BYTES=9\n'
    printf 'M82C_PROCESS_RECONSTRUCTED_BYTES=96\n'
    printf 'M82C_INDEPENDENT_PROCESS_REPLAY=PASS\n'
    printf 'M82C_SINGLETON_PAYLOAD_BYTES=0\n'
    printf 'M82C_SINGLETON_RECONSTRUCTED_BYTES=48\n'
    printf 'M82C_SINGLETON_PROCESS_REPLAY=PASS\n'
    printf 'M82C_MALFORMED_PROCESS_REJECTIONS=8\n'
    printf 'M82C_MALFORMED_PROCESS_CONTROLS=PASS\n'
} > "$run/process-summary.txt"

printf '\nM8.2c ORIGINAL REFERENCE STREAM\n'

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

cmp "$run/reference-first16.bin" "$m82b/reference-first16.bin"

cmp \
    "$run/reference-first16.bin" \
    docs/vision-evidence-m7g/reference-first16.bin

printf 'M82C_REFERENCE_STREAM=PASS\n'

printf '\nM8.2c SERIAL WORKSPACE REGRESSION\n'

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
    printf "M82C_WORKSPACE_PASSED=%d\n", passed
    printf "M82C_WORKSPACE_FAILED=%d\n", failed
    printf "M82C_WORKSPACE_IGNORED=%d\n", ignored

    if (groups == 0 || passed != 441 || failed != 0 || ignored != 1)
        exit 1
}
' "$run/workspace-regression.txt" \
    | tee "$run/workspace-summary.txt"

printf '\nM8.2c PROTECTED SOURCE POSTFLIGHT\n'

capture "$run/postflight.txt" verify_protected

shasum -a 256 -c "$run/m82c-source-sha256.txt"

(
    cd "$run"

    shasum -a 256 \
        selector-matrix.csv \
        selector-matrix-reproduced.csv \
        parent-projection.csv \
        test-summary.txt \
        payload-summary.txt \
        process-summary.txt \
        process-proof/* \
        reference-first16.bin \
        workspace-summary.txt \
        preflight.txt \
        postflight.txt \
        > evidence-sha256.txt

    shasum -a 256 -c evidence-sha256.txt
)

{
    printf 'MILESTONE=M8.2c\n'
    printf 'SPECIFICATION=vision-m8-selector-be-v1\n'

    cat "$run/test-summary.txt"
    cat "$run/payload-summary.txt"
    cat "$run/process-summary.txt"
    cat "$run/workspace-summary.txt"

    printf 'M82C_PARENT_MATRIX_AGREEMENT=PASS\n'
    printf 'M82C_MATRIX_REPRODUCTION=PASS\n'
    printf 'M82C_REFERENCE_STREAM_SHA256=%s\n' "$actual"
    printf 'M82C_REFERENCE_STREAM=PASS\n'
    printf 'M82C_PARENT_SOURCE_INTEGRITY=PASS\n'
    printf 'M82C_PROTECTED_SOURCE_INTEGRITY=PASS\n'
    printf 'M82C_WORKSPACE_EXECUTION=SERIAL\n'
    printf 'M82C_WORKSPACE_REGRESSION=PASS\n'
    printf 'M82C_BINARY_PACKING=PASS\n'
    printf 'M82C_STANDALONE_METADATA=DEFERRED\n'
    printf 'M82C_INDEPENDENT_DATA_ADVANTAGE=NOT_ESTABLISHED\n'
    printf 'M82C_ACCEPTANCE=PASS\n'
} | tee "$run/acceptance.txt"

printf '\nM82C_EVIDENCE_DIRECTORY=%s\n' "$run"

printf '\nM8.2c VERIFICATION COMPLETE\n'
