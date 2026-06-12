set -euo pipefail

MODE="${1:-quick}"

: "${K8DNZ_LOCAL_MIX_JOBS:=2}"
: "${K8DNZ_APEX_MAP_SWEEP_JOBS:=2}"
: "${K8DNZ_REPLAY_JOBS:=4}"
: "${K8DNZ_SURFACE_JOBS:=3}"
: "${K8DNZ_BODY_VALIDATE_TOP_K:=3}"
: "${K8DNZ_COMPARE_SURFACES_ON_REPLAY:=0}"
: "${K8DNZ_RUN_TESTS:=0}"
: "${K8DNZ_PRODUCTION_ARTIFACT_MODE:=compact}"

: "${K8DNZ_QUICK_INPUT:=text/Genesis1.txt}"
: "${K8DNZ_QUICK_LABEL:=g1_quick_bridge}"
: "${K8DNZ_QUICK_WINDOWS:=16}"
: "${K8DNZ_QUICK_OBJECTIVE:=closure-total}"
: "${K8DNZ_QUICK_BRIDGE:=1}"
: "${K8DNZ_QUICK_REPLAY:=1}"
: "${K8DNZ_QUICK_COMPARE_SURFACES:=1}"
: "${K8DNZ_QUICK_EXACT_SUBSET_LIMIT:=20}"
: "${K8DNZ_QUICK_REPLAY_ARK2:=1}"
: "${K8DNZ_QUICK_STATUS_GREP:=1}"

export K8DNZ_LOCAL_MIX_JOBS
export K8DNZ_APEX_MAP_SWEEP_JOBS
export K8DNZ_REPLAY_JOBS
export K8DNZ_SURFACE_JOBS
export K8DNZ_BODY_VALIDATE_TOP_K
export K8DNZ_COMPARE_SURFACES_ON_REPLAY
export K8DNZ_PRODUCTION_ARTIFACT_MODE

cargo build -p k8dnz-cli --bin apex_law_program --bin apex_law_program_audit

if [ "$K8DNZ_RUN_TESTS" = "1" ]; then
  cargo test -p k8dnz-cli --bin apex_law_program
  cargo test -p k8dnz-cli --bin apex_law_program_audit
fi

LAW_BIN="target/debug/apex_law_program"
AUDIT_BIN="target/debug/apex_law_program_audit"

status_grep() {
  local pattern='^(artifact_kind|artifact_bytes|production_artifact_bytes|production_bytes_saved_exact|replay_status|decode_path|used_source_slices|recipe_reference_mode|selected_window_materialization_status|decoder_gap_missing_fields|standalone_decode_ready|decoded_output_status|next_step)='
  grep -E "$pattern" "$@" 2>/dev/null || true
}

run_replay_command() {
  local artifact_path="$1"
  local out_report="$2"
  local compare_surfaces="$3"

  if [ "$compare_surfaces" = "1" ]; then
    "$LAW_BIN" replay --artifact "$artifact_path" --compare-surfaces --out-report "$out_report"
  else
    "$LAW_BIN" replay --artifact "$artifact_path" --out-report "$out_report"
  fi
}

build_case() {
  local label="$1"
  shift

  local artifact="/tmp/${label}.aklp"
  local ark2_artifact="/tmp/${label}.ark2"
  local build_report="/tmp/${label}_build.txt"
  local replay_report="/tmp/${label}_replay.txt"
  local ark2_replay_report="/tmp/${label}_ark2_replay.txt"

  echo "== build_case ${label}: build =="
  "$LAW_BIN" build "$@" --out "$artifact" --out-ark2 "$ark2_artifact" --out-report "$build_report"

  echo "== build_case ${label}: replay =="
  run_replay_command "$artifact" "$replay_report" "$K8DNZ_COMPARE_SURFACES_ON_REPLAY"

  if [ -f "$ark2_artifact" ]; then
    echo "== build_case ${label}: production replay =="
    if ! run_replay_command "$ark2_artifact" "$ark2_replay_report" "0"; then
      echo "apex-law-program build_case: production replay exited non-zero artifact=${ark2_artifact}"
    fi
  fi

  echo "built_case=${label}"
  echo "artifact=${artifact}"
  echo "production_artifact=${ark2_artifact}"
  echo "build_report=${build_report}"
  echo "replay_report=${replay_report}"
  echo "production_replay_report=${ark2_replay_report}"
  echo
}

run_quick_mode() {
  local artifact="/tmp/${K8DNZ_QUICK_LABEL}.aklp"
  local ark2_artifact="/tmp/${K8DNZ_QUICK_LABEL}.ark2"
  local build_report="/tmp/${K8DNZ_QUICK_LABEL}_build.txt"
  local replay_report="/tmp/${K8DNZ_QUICK_LABEL}_replay.txt"
  local ark2_replay_report="/tmp/${K8DNZ_QUICK_LABEL}_ark2_replay.txt"
  local use_bridge=0
  local use_compare=0

  if [ "$K8DNZ_QUICK_BRIDGE" = "1" ]; then
    use_bridge=1
  fi

  echo "== quick build ${K8DNZ_QUICK_LABEL} =="
  if [ "$use_bridge" = "1" ]; then
    "$LAW_BIN" build \
      --recipe configs/tuned_validated.k8r \
      --in "$K8DNZ_QUICK_INPUT" \
      --window-bytes 256 \
      --step-bytes 256 \
      --max-windows "$K8DNZ_QUICK_WINDOWS" \
      --seed-count 64 \
      --chunk-sweep 32,64 \
      --boundary-band-sweep 8,12 \
      --field-margin-sweep 4,8 \
      --newline-demote-margin-sweep 0,4 \
      --local-chunk-sweep 32,64,96,128 \
      --tune-default-body \
      --default-body-chunk-sweep 64,96,128 \
      --body-select-objective "$K8DNZ_QUICK_OBJECTIVE" \
      --closure-bridge-first \
      --emit-body-scoreboard \
      --min-override-gain-exact 1 \
      --exact-subset-limit "$K8DNZ_QUICK_EXACT_SUBSET_LIMIT" \
      --out "$artifact" \
      --out-ark2 "$ark2_artifact" \
      --out-report "$build_report"
  else
    "$LAW_BIN" build \
      --recipe configs/tuned_validated.k8r \
      --in "$K8DNZ_QUICK_INPUT" \
      --window-bytes 256 \
      --step-bytes 256 \
      --max-windows "$K8DNZ_QUICK_WINDOWS" \
      --seed-count 64 \
      --chunk-sweep 32,64 \
      --boundary-band-sweep 8,12 \
      --field-margin-sweep 4,8 \
      --newline-demote-margin-sweep 0,4 \
      --local-chunk-sweep 32,64,96,128 \
      --tune-default-body \
      --default-body-chunk-sweep 64,96,128 \
      --body-select-objective "$K8DNZ_QUICK_OBJECTIVE" \
      --emit-body-scoreboard \
      --min-override-gain-exact 1 \
      --exact-subset-limit "$K8DNZ_QUICK_EXACT_SUBSET_LIMIT" \
      --out "$artifact" \
      --out-ark2 "$ark2_artifact" \
      --out-report "$build_report"
  fi

  echo "built_case=${K8DNZ_QUICK_LABEL}"
  echo "artifact=${artifact}"
  echo "production_artifact=${ark2_artifact}"
  echo "build_report=${build_report}"

  if [ "$K8DNZ_QUICK_REPLAY" = "1" ]; then
    if [ "$K8DNZ_QUICK_COMPARE_SURFACES" = "1" ]; then
      use_compare=1
    fi

    echo "== quick replay ${K8DNZ_QUICK_LABEL} =="
    run_replay_command "$artifact" "$replay_report" "$use_compare"

    if [ "$K8DNZ_QUICK_REPLAY_ARK2" = "1" ] && [ -f "$ark2_artifact" ]; then
      echo "== quick production replay ${K8DNZ_QUICK_LABEL} =="
      if ! run_replay_command "$ark2_artifact" "$ark2_replay_report" "0"; then
        echo "apex-law-program quick: production replay exited non-zero artifact=${ark2_artifact}"
      fi
    fi

    echo "replay_report=${replay_report}"
    echo "production_replay_report=${ark2_replay_report}"

    if [ "$K8DNZ_QUICK_STATUS_GREP" = "1" ]; then
      status_grep "$build_report" "$replay_report" "$ark2_replay_report"
      echo
    fi

    "$AUDIT_BIN" \
      --case "${K8DNZ_QUICK_LABEL}|${build_report}|${replay_report}"
  else
    echo
    cat "$build_report"
  fi
}

run_truth_mode() {
  local out="/tmp/apex_law_program_truth_audit.txt"
  : > "$out"

  for windows in 12 16 20; do
    for bridge in off on; do
      local label="g1_closure_w${windows}_bridge_${bridge}"
      local artifact="/tmp/${label}.aklp"
      local build_report="/tmp/${label}_build.txt"
      local replay_report="/tmp/${label}_replay.txt"

      if [ "$bridge" = "on" ]; then
        "$LAW_BIN" build \
          --recipe configs/tuned_validated.k8r \
          --in text/Genesis1.txt \
          --window-bytes 256 \
          --step-bytes 256 \
          --max-windows "$windows" \
          --seed-count 64 \
          --chunk-sweep 32,64 \
          --boundary-band-sweep 8,12 \
          --field-margin-sweep 4,8 \
          --newline-demote-margin-sweep 0,4 \
          --local-chunk-sweep 32,64,96,128 \
          --tune-default-body \
          --default-body-chunk-sweep 64,96,128 \
          --body-select-objective closure-total \
          --closure-bridge-first \
          --skip-compare-surfaces \
          --emit-body-scoreboard \
          --min-override-gain-exact 1 \
          --exact-subset-limit "$windows" \
          --out "$artifact" \
          --out-report "$build_report"
      else
        "$LAW_BIN" build \
          --recipe configs/tuned_validated.k8r \
          --in text/Genesis1.txt \
          --window-bytes 256 \
          --step-bytes 256 \
          --max-windows "$windows" \
          --seed-count 64 \
          --chunk-sweep 32,64 \
          --boundary-band-sweep 8,12 \
          --field-margin-sweep 4,8 \
          --newline-demote-margin-sweep 0,4 \
          --local-chunk-sweep 32,64,96,128 \
          --tune-default-body \
          --default-body-chunk-sweep 64,96,128 \
          --body-select-objective closure-total \
          --skip-compare-surfaces \
          --emit-body-scoreboard \
          --min-override-gain-exact 1 \
          --exact-subset-limit "$windows" \
          --out "$artifact" \
          --out-report "$build_report"
      fi

      "$LAW_BIN" replay \
        --artifact "$artifact" \
        --compare-surfaces \
        --out-report "$replay_report"

      "$AUDIT_BIN" \
        --case "${label}|${build_report}|${replay_report}" \
        >> "$out"
    done
  done

  cat "$out"
}

run_matrix_mode() {
  local mode="$1"

  COMMON_G12=(
    --recipe configs/tuned_validated.k8r
    --in text/Genesis1.txt
    --in text/Genesis2.txt
    --window-bytes 256
    --step-bytes 256
    --max-windows 12
    --seed-count 64
    --chunk-sweep 32,64
    --boundary-band-sweep 8,12
    --field-margin-sweep 4,8
    --newline-demote-margin-sweep 0,4
    --local-chunk-sweep 32,64,96,128
    --tune-default-body
    --default-body-chunk-sweep 64,96,128
    --emit-body-scoreboard
    --min-override-gain-exact 1
    --exact-subset-limit 12
  )

  COMMON_G1=(
    --recipe configs/tuned_validated.k8r
    --in text/Genesis1.txt
    --window-bytes 256
    --step-bytes 256
    --max-windows 12
    --seed-count 64
    --chunk-sweep 32,64
    --boundary-band-sweep 8,12
    --field-margin-sweep 4,8
    --newline-demote-margin-sweep 0,4
    --local-chunk-sweep 32,64,96,128
    --tune-default-body
    --default-body-chunk-sweep 64,96,128
    --emit-body-scoreboard
    --min-override-gain-exact 1
    --exact-subset-limit 12
  )

  build_case g12_codec_selected_total "${COMMON_G12[@]}" --body-select-objective selected-total
  build_case g12_closure_default_total "${COMMON_G12[@]}" --body-select-objective closure-total
  build_case g1_codec_selected_total "${COMMON_G1[@]}" --body-select-objective selected-total
  build_case g1_closure_default_total "${COMMON_G1[@]}" --body-select-objective closure-total

  if [ "$mode" = "full" ]; then
    build_case g12_frontier_selected_target "${COMMON_G12[@]}" --body-select-objective selected-target
    build_case g1_frontier_selected_target "${COMMON_G1[@]}" --body-select-objective selected-target
  fi

  AUDIT_ARGS=(
    --case "g12_codec_selected_total|/tmp/g12_codec_selected_total_build.txt|/tmp/g12_codec_selected_total_replay.txt"
    --case "g12_closure_default_total|/tmp/g12_closure_default_total_build.txt|/tmp/g12_closure_default_total_replay.txt"
    --case "g1_codec_selected_total|/tmp/g1_codec_selected_total_build.txt|/tmp/g1_codec_selected_total_replay.txt"
    --case "g1_closure_default_total|/tmp/g1_closure_default_total_build.txt|/tmp/g1_closure_default_total_replay.txt"
  )

  if [ "$mode" = "full" ]; then
    AUDIT_ARGS+=(
      --case "g12_frontier_selected_target|/tmp/g12_frontier_selected_target_build.txt|/tmp/g12_frontier_selected_target_replay.txt"
      --case "g1_frontier_selected_target|/tmp/g1_frontier_selected_target_build.txt|/tmp/g1_frontier_selected_target_replay.txt"
    )
  fi

  "$AUDIT_BIN" "${AUDIT_ARGS[@]}" > /tmp/apex_law_program_audit.txt
  cat /tmp/apex_law_program_audit.txt
}

case "$MODE" in
  quick)
    run_quick_mode
    ;;
  matrix)
    run_matrix_mode matrix
    ;;
  full)
    run_matrix_mode full
    ;;
  truth)
    run_truth_mode
    ;;
  *)
    echo "unsupported mode: $MODE"
    echo "expected one of: quick, matrix, full, truth"
    exit 1
    ;;
esac
