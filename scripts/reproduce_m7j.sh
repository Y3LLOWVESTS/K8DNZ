set -euo pipefail

export LC_ALL=C

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

cd "$repo"

mode=full

case "${1:-}" in
    "")
        ;;
    --quick)
        mode=quick
        ;;
    *)
        printf 'Usage: bash scripts/reproduce_m7j.sh [--quick]\n' >&2
        exit 2
        ;;
esac

test "$#" -le 1

unset UPDATE_GOLDENS

test -f Cargo.toml
test -f Cargo.lock

mkdir -p target

run=$(mktemp -d "$repo/target/m7j6-reproduction.XXXXXX")

snapshot="$run/source"

mkdir -p "$snapshot" "$run/tmp" "$run/proofs"

export TMPDIR="$run/tmp"

printf 'M7J6_WORKSPACE=%s\n' "$run"
printf 'M7J6_MODE=%s\n' "$mode"

verify_history() {
    local root="$1"
    local part

    (
        cd "$root"

        shasum -a 256 -c \
            docs/vision-evidence-m7g/protected-source-hashes.txt

        shasum -a 256 -c \
            docs/vision-evidence-m7h/specification-sha256.txt

        shasum -a 256 -c \
            docs/vision-evidence-m7j/m7j5/repository-sha256.txt

        cd docs/vision-evidence-m7g

        shasum -a 256 -c evidence-sha256.txt
    )

    (
        cd "$root/docs/vision-evidence-m7i/regression"

        shasum -a 256 -c evidence-sha256.txt
    )

    (
        cd "$root/docs/vision-evidence-m7i/consolidation"

        shasum -a 256 -c consolidation-sha256.txt
    )

    for part in m7j1 m7j2 m7j3 m7j4; do
        (
            cd "$root/docs/vision-evidence-m7j/$part"

            shasum -a 256 -c evidence-sha256.txt
        )
    done
}

verify_history "$repo" \
    | tee "$run/history-preflight.txt"

paths=(
    Cargo.toml
    Cargo.lock
    crates
    scripts/verify_m7j_api.sh
    scripts/reproduce_m7j.sh
    docs/vision-wave-m7h.md
    docs/vision-wave-m7j.md
    docs/vision-evidence-m7d/temporal-distribution.csv
    docs/vision-evidence-m7g
    docs/vision-evidence-m7h
    docs/vision-evidence-m7i
    docs/vision-evidence-m7j/m7j1
    docs/vision-evidence-m7j/m7j2
    docs/vision-evidence-m7j/m7j3
    docs/vision-evidence-m7j/m7j4
    docs/vision-evidence-m7j/m7j5
)

for path in \
    .gitignore \
    configs \
    tests \
    text \
    fixtures \
    rustfmt.toml \
    clippy.toml \
    .cargo/config.toml \
    .cargo/config \
    README.md \
    LICENSE \
    LICENSE-APACHE \
    LICENSE-MIT
do
    if test -e "$path"; then
        paths+=("$path")
    fi
done

tar \
    --exclude='.git' \
    --exclude='*/.git' \
    --exclude='*/target' \
    --exclude='*/artifacts' \
    --exclude='*/scratch' \
    --exclude='*/generated' \
    --exclude='*/raw-logs' \
    --exclude='*/.DS_Store' \
    --exclude='*/circular_coverage' \
    --exclude='*/coupled_schedules' \
    --exclude='*/mandatory_coverage' \
    --exclude='*/frontier_refinement' \
    -cf - "${paths[@]}" \
    | (
        cd "$snapshot"
        tar -xf -
    )

test ! -e "$snapshot/.git"

find "$snapshot" -type l -print \
    > "$run/symlinks.txt"

if test -s "$run/symlinks.txt"; then
    printf 'Unexpected symlinks in reproduction inputs:\n' >&2
    cat "$run/symlinks.txt" >&2
    exit 1
fi

(
    cd "$snapshot"

    find . -type f \
        -exec shasum -a 256 {} + \
        | sort -k2
) > "$run/reproduction-inputs.sha256"

test -s "$run/reproduction-inputs.sha256"

(
    cd "$repo"

    shasum -a 256 -c "$run/reproduction-inputs.sha256"
) > "$run/input-integrity.txt"

verify_history "$snapshot" \
    > "$run/snapshot-integrity.txt"

printf 'M7J6_SNAPSHOT_INTEGRITY=PASS\n'

{
    rustc --version --verbose
    cargo --version
} > "$run/toolchain.txt"

archive="$snapshot/docs/vision-evidence-m7j"

cmp \
    "$archive/m7j1/circular_coverage.rs" \
    "$archive/m7j2/circular_coverage.rs"

cmp \
    "$archive/m7j1/circular_coverage.rs" \
    "$archive/m7j3/circular_coverage.rs"

cmp \
    "$archive/m7j1/circular_coverage.rs" \
    "$archive/m7j4/circular_coverage.rs"

cmp \
    "$archive/m7j3/mandatory_coverage.rs" \
    "$archive/m7j4/mandatory_coverage.rs"

cmp \
    "$archive/m7j1/frontier-bounds.csv" \
    "$archive/m7j2/m7j1-frontier.csv"

cmp \
    "$archive/m7j2/frontier-bounds.csv" \
    "$archive/m7j3/m7j2-frontier.csv"

cmp \
    "$archive/m7j2/certified-schedules.csv" \
    "$archive/m7j3/m7j2-schedules.csv"

cmp \
    "$archive/m7j3/frontier-bounds.csv" \
    "$archive/m7j4/m7j3-frontier.csv"

cmp \
    "$archive/m7j3/certified-schedules.csv" \
    "$archive/m7j4/m7j3-schedules.csv"

printf 'M7J6_RESEARCH_CHAIN=PASS\n'

reproduce_stage() {
    local part="$1"
    local program="$2"
    local work="$run/proofs/$part"
    local file

    shift 2

    mkdir -p "$work"

    for file in "$@"; do
        cp "$archive/$part/$file" "$work/"
    done

    (
        cd "$work"

        rustc \
            --edition=2021 \
            -C opt-level=3 \
            -C overflow-checks=yes \
            "$program.rs" \
            -o "$program"

        "./$program" | tee reproduced-report.txt

        cmp \
            reproduced-report.txt \
            "$archive/$part/report.txt"

        for file in \
            frontier-bounds.csv \
            horizon-coverage.csv \
            certified-schedules.csv
        do
            if test -f "$file"; then
                cmp "$file" "$archive/$part/$file"
            fi
        done

        if grep -q '^FRONTIER ' reproduced-report.txt; then
            head -n 1 "$archive/$part/frontier-bounds.csv" \
                > reproduced-frontier.csv

            sed -n '/^FRONTIER [0-9]/s/^FRONTIER //p' reproduced-report.txt \
                >> reproduced-frontier.csv

            cmp \
                reproduced-frontier.csv \
                "$archive/$part/frontier-bounds.csv"
        fi

        if grep -q '^SCHEDULE ' reproduced-report.txt; then
            head -n 1 "$archive/$part/certified-schedules.csv" \
                > reproduced-schedules.csv

            sed -n '/^SCHEDULE [0-9]/s/^SCHEDULE //p' reproduced-report.txt \
                >> reproduced-schedules.csv

            cmp \
                reproduced-schedules.csv \
                "$archive/$part/certified-schedules.csv"
        fi
    )

    printf 'REPRODUCED_STAGE=%s\n' "$part"
}

reproduce_stage \
    m7j1 circular_coverage \
    circular_coverage.rs

reproduce_stage \
    m7j2 coupled_schedules \
    circular_coverage.rs \
    coupled_schedules.rs \
    m7j1-frontier.csv

reproduce_stage \
    m7j3 mandatory_coverage \
    circular_coverage.rs \
    mandatory_coverage.rs \
    m7j2-frontier.csv \
    m7j2-schedules.csv

if test "$mode" = full; then
    reproduce_stage \
        m7j4 frontier_refinement \
        circular_coverage.rs \
        mandatory_coverage.rs \
        frontier_refinement.rs \
        m7j3-frontier.csv \
        m7j3-schedules.csv
fi

cd "$snapshot"

export CARGO_TARGET_DIR="$snapshot/target"

bash scripts/verify_m7j_api.sh \
    2>&1 | tee "$run/api-reproduction.txt"

for file in \
    acceptance.txt \
    api-certificates.txt \
    repository-sha256.txt
do
    cmp \
        "$repo/docs/vision-evidence-m7j/m7j5/$file" \
        "$snapshot/docs/vision-evidence-m7j/m7j5/$file"
done

printf 'M7J6_API_REPRODUCTION=PASS\n'

cargo test --frozen --workspace \
    2>&1 | tee "$run/workspace-tests.txt"

awk '
    /^test result:/ {
        targets++
        passed += $4
        failed += $6
        ignored += $8
    }
    END {
        printf "M7J6_TEST_TARGETS=%d\n", targets
        printf "M7J6_TESTS_PASSED=%d\n", passed
        printf "M7J6_TESTS_FAILED=%d\n", failed
        printf "M7J6_TESTS_IGNORED=%d\n", ignored

        if (targets != 59 ||
            passed != 421 ||
            failed != 0 ||
            ignored != 1) {
            exit 1
        }
    }
' "$run/workspace-tests.txt" \
    | tee "$run/workspace-summary.txt"

cargo build --frozen \
    -p k8dnz-cli \
    --bin vision \
    2>&1 | tee "$run/reference-build.txt"

mkdir -p "$run/reference-cwd"

(
    cd "$run/reference-cwd"

    "$snapshot/target/debug/vision" \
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
    "$snapshot/docs/vision-evidence-m7g/reference-first16.bin"

printf 'M7J6_REFERENCE_BYTES=96\n'
printf 'M7J6_REFERENCE_SHA256=%s\n' "$actual"
printf 'M7J6_REFERENCE_STREAM=PASS\n'

verify_history "$snapshot" \
    > "$run/snapshot-postflight.txt"

cd "$repo"

verify_history "$repo" \
    > "$run/history-postflight.txt"

shasum -a 256 -c "$run/reproduction-inputs.sha256" \
    > "$run/input-postflight.txt"

printf 'M7J6_ORIGINAL_INPUTS_UNCHANGED=PASS\n'

if test "$mode" = quick; then
    printf 'M7J6_QUICK_REPRODUCTION=PASS\n'
    printf 'M7J6_FULL_REPRODUCTION=NOT_RUN\n'
    printf 'M7J6_WORKSPACE=%s\n' "$run"
    exit 0
fi

compact="$run/compact"

mkdir -p "$compact"

cp \
    "$run/reference-first16.bin" \
    "$run/toolchain.txt" \
    "$run/reproduction-inputs.sha256" \
    "$run/workspace-summary.txt" \
    "$compact/"

{
    printf 'MILESTONE=M7j-v1\n'
    printf 'M7J6_HISTORICAL_EVIDENCE=PASS\n'
    printf 'M7J6_SNAPSHOT_INTEGRITY=PASS\n'
    printf 'M7J6_RESEARCH_CHAIN=PASS\n'
    printf 'M7J6_REPRODUCED_RESEARCH_STAGES=4\n'
    printf 'M7J6_API_REPRODUCTION=PASS\n'

    cat "$run/workspace-summary.txt"

    printf 'M7J6_REFERENCE_BYTES=96\n'
    printf 'M7J6_REFERENCE_SHA256=%s\n' "$actual"
    printf 'M7J6_REFERENCE_STREAM=PASS\n'
    printf 'M7J6_ORIGINAL_INPUTS_UNCHANGED=PASS\n'
    printf 'M7J6_PRODUCTION_SOURCE_CHANGES=0\n'
    printf 'M7J6_FRONTIER_ROWS=28\n'
    printf 'M7J6_EXACT_ROWS=2\n'
    printf 'M7J6_BOUNDED_ROWS=26\n'
    printf 'M7J6_FULL_REPRODUCTION=PASS\n'
    printf 'M7J6_COMPLETE=PASS\n'
    printf 'M8_AUTHORIZED=NO\n'
    printf 'DISTRIBUTED_CHECKOUT_VERIFICATION=PENDING\n'
} > "$compact/acceptance.txt"

(
    cd "$compact"

    shasum -a 256 \
        acceptance.txt \
        reference-first16.bin \
        reproduction-inputs.sha256 \
        toolchain.txt \
        workspace-summary.txt \
        > evidence-sha256.txt

    shasum -a 256 -c evidence-sha256.txt
)

destination="$repo/docs/vision-evidence-m7j/m7j6"

if test -e "$destination"; then
    (
        cd "$destination"

        shasum -a 256 -c evidence-sha256.txt
    )

    cmp \
        "$compact/acceptance.txt" \
        "$destination/acceptance.txt"

    cmp \
        "$compact/reference-first16.bin" \
        "$destination/reference-first16.bin"

    printf 'M7J6_EXISTING_EVIDENCE_PRESERVED=PASS\n'
else
    mv "$compact" "$destination"
fi

printf '\nM7J6 FINAL ACCEPTANCE\n'

cat "$destination/acceptance.txt"

printf '\nM7J6_EVIDENCE=docs/vision-evidence-m7j/m7j6\n'
printf 'M7J6_WORKSPACE=%s\n' "$run"
