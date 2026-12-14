set -euo pipefail
export LC_ALL=C
export RUST_TEST_THREADS=1
unset UPDATE_GOLDENS
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"
export CARGO_TARGET_DIR="$repo/target"
parent="$repo/artifacts/logs/m8.3a/run.B4L19M"
root="$repo/artifacts/logs/m8.3b"
mkdir -p "$root"
run=$(mktemp -d "$root/run.XXXXXX")
mkdir -p "$run/tmp" "$run/reference-cwd"
export TMPDIR="$run/tmp"
printf 'M83B_RUN_DIRECTORY=%s\n' "$run"
trap 'rc=$?; if [ "$rc" -ne 0 ]; then printf "M83B_CHECKPOINT=FAILED_OR_LIMITED\nexit=%s\n" "$rc" > "$run/failure.txt"; printf "Stopped; logs: %s\n" "$run" >&2; fi' EXIT
verify_parents() {
    local item marker source
    while IFS='|' read -r item marker source; do
        grep -Fxq "$marker" "$repo/artifacts/logs/$item/acceptance.txt" || return 1
        shasum -a 256 -c "$repo/artifacts/logs/$item/$source" || return 1
        (cd "$repo/artifacts/logs/$item" && shasum -a 256 -c evidence-sha256.txt) || return 1
    done <<'PARENTS'
m8.1/run.1DE9uh|M8_ACCEPTANCE=PASS|m8-source-sha256.txt
m8.2a/run.NsXV8w|M82A_ACCEPTANCE=PASS|m82a-source-sha256.txt
m8.2b/run.d7TED6|M82B_ACCEPTANCE=PASS|m82b-source-sha256.txt
m8.2c/run.o53jwn|M82C_ACCEPTANCE=PASS|m82c-source-sha256.txt
m8.3a/run.B4L19M|M83A_ACCEPTANCE=PASS|m83a-source-sha256.txt
PARENTS
    shasum -a 256 -c docs/vision-evidence-m7g/protected-source-hashes.txt || return 1
    shasum -a 256 -c docs/vision-evidence-m7h/specification-sha256.txt || return 1
    (cd docs/vision-evidence-m7g && shasum -a 256 -c evidence-sha256.txt) || return 1
    (cd docs/vision-evidence-m7j/m7j4 && shasum -a 256 -c evidence-sha256.txt) || return 1
    cmp docs/vision-evidence-m7i/consolidation/vision_wave_b_observation_schedules.rs crates/k8dnz-core/tests/vision_wave_b_observation_schedules.rs || return 1
}
capture() {
    local logfile=$1
    shift
    printf 'RUN: %s\n' "$logfile"
    if "$@" > "$run/$logfile" 2>&1; then
        printf 'PASS: %s\n' "$logfile"
    else
        tail -n 100 "$run/$logfile" >&2
        return 1
    fi
}
test "$(git rev-parse --abbrev-ref HEAD)" = vision/fixed-frustum-v1
{
    git status --short --branch
    git rev-parse HEAD
    rustc --version
    cargo --version
    printf 'state_limit=250000\nposition_limit=30000000\n'
} > "$run/environment.txt"
capture preflight.txt verify_parents
shasum -a 256 docs/vision-m8.3b.md docs/vision-evidence-m8/m8.3b/joint_automaton.rs crates/k8dnz-core/tests/vision_m8_joint_automaton.rs scripts/verify_m8_joint_automaton.sh > "$run/new-source-sha256.txt"
if [ -n "${K8DNZ_M83B_SNAPSHOT_MANIFEST:-}" ]; then
    capture snapshot-preflight.txt shasum -a 256 -c "$K8DNZ_M83B_SNAPSHOT_MANIFEST"
else
    printf 'External snapshot manifest required; run the installer first.\n' >&2
    exit 1
fi
export K8DNZ_M83B_DEMO_OUT="$run/demo.bin"
capture compile.txt cargo test --frozen -p k8dnz-core --test vision_m8_joint_automaton --no-run
capture focused.txt cargo test --frozen -p k8dnz-core --test vision_m8_joint_automaton -- --nocapture --test-threads=1 --skip production_matrix
for marker in M83B_SMALL_DOMAINS=3850 M83B_SMALL_TARGETS=17174 M83B_INTERSECTION_CONTROLS=2048 M83B_BOUNDARIES=PASS M83B_DEMO_RANK=287025560065507305718 M83B_DEMO=PASS M83B_PULSE_BOUNDARY=PASS; do
    grep -Fxq "$marker" "$run/focused.txt"
done
grep -Fq '5 passed; 0 failed; 0 ignored' "$run/focused.txt"
test "$(wc -c < "$run/demo.bin" | tr -d '[:space:]')" = 96
test "$(shasum -a 256 "$run/demo.bin" | cut -d ' ' -f 1)" = dca06a67a65564b9846329b53a4dbf200727b7a746977144b896918a88edc1cb
capture matrix.txt cargo test --frozen -p k8dnz-core --test vision_m8_joint_automaton production_matrix -- --nocapture --test-threads=1
grep -Fxq M83B_MATRIX_ROWS=272 "$run/matrix.txt"
grep -E '^M83B_(HEADER|ROW),' "$run/matrix.txt" | sed -E 's/^M83B_(HEADER|ROW),//' > "$run/joint-matrix.csv"
test "$(grep -c '^M83B_ROW,' "$run/matrix.txt")" -eq 272
capture matrix-reproduced.txt cargo test --frozen -p k8dnz-core --test vision_m8_joint_automaton production_matrix -- --nocapture --test-threads=1
grep -E '^M83B_(HEADER|ROW),' "$run/matrix-reproduced.txt" | sed -E 's/^M83B_(HEADER|ROW),//' > "$run/joint-matrix-reproduced.csv"
cmp "$run/joint-matrix.csv" "$run/joint-matrix-reproduced.csv"
capture parent-matrix.txt cargo test --frozen -p k8dnz-core --test vision_m8_joint_union production_matrix -- --nocapture --test-threads=1
grep -E '^M83_(HEADER|ROW),' "$run/parent-matrix.txt" | sed -E 's/^M83_(HEADER|ROW),//' > "$run/parent-matrix.csv"
cmp "$run/parent-matrix.csv" "$parent/joint-matrix.csv"
capture reference-build.txt cargo build --frozen -p k8dnz-cli --bin vision
(cd "$run/reference-cwd" && "$CARGO_TARGET_DIR/debug/vision" --pairs 16 --max-ticks 4096 --seed 0 --raw > "$run/reference-first16.bin" 2> "$run/reference-run.txt")
test "$(wc -c < "$run/reference-first16.bin" | tr -d '[:space:]')" = 96
test "$(shasum -a 256 "$run/reference-first16.bin" | cut -d ' ' -f 1)" = e912e64067b89d53f0bd11e9c32eede2f426aae692a0d4e096401544dcec5aa6
cmp "$run/reference-first16.bin" docs/vision-evidence-m7g/reference-first16.bin
cmp "$run/reference-first16.bin" "$repo/artifacts/logs/m8.2c/run.o53jwn/reference-first16.bin"
capture workspace-regression.txt cargo test --frozen --workspace -- --test-threads=1
awk '/^test result:/ { p += $4; f += $6; i += $8; n++ } END {printf "passed=%d\nfailed=%d\nignored=%d\n",p,f,i; if (!n || p!=452 || f!=0 || i!=1) exit 1}' "$run/workspace-regression.txt" > "$run/workspace-summary.txt"
grep '^test .* \.\.\. ' "$parent/workspace-regression.txt" | sort > "$run/parent-test-inventory.txt"
grep '^test .* \.\.\. ' "$run/workspace-regression.txt" | sort > "$run/current-test-inventory.txt"
comm -23 "$run/parent-test-inventory.txt" "$run/current-test-inventory.txt" > "$run/missing-parent-tests.txt"
test ! -s "$run/missing-parent-tests.txt"
capture postflight.txt verify_parents
capture new-source-postflight.txt shasum -a 256 -c "$run/new-source-sha256.txt"
capture snapshot-postflight.txt shasum -a 256 -c "$K8DNZ_M83B_SNAPSHOT_MANIFEST"
{
    printf 'M83B_CHECKPOINT=PASS\nM83B_ACCEPTANCE=PENDING_EXTERNAL_REVIEW_FIXTURE\n'
    printf 'M83B_FULL_SEED_SPACE=NOT_ESTABLISHED\nM83B_INDEPENDENT_DATA_ADVANTAGE=NOT_ESTABLISHED\n'
    cat "$run/workspace-summary.txt"
} > "$run/candidate-status.txt"
(cd "$run" && for f in ./*; do if [ -f "$f" ] && [ "$f" != ./evidence-sha256.txt ]; then shasum -a 256 "$f"; fi; done > evidence-sha256.txt && shasum -a 256 -c evidence-sha256.txt >/dev/null)
cat "$run/candidate-status.txt"
printf 'M83B_EVIDENCE_DIRECTORY=%s\n' "$run"
