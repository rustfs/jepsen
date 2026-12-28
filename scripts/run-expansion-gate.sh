#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 3 || $# -gt 5 ]]; then
  echo "Usage: $0 <linux-rustfs-binary> <sha256> <fresh-output-dir> [--smoke] [--large]" >&2
  exit 2
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."
candidate="$(realpath "$1")"
candidate_digest="$2"
gate_output="$3"
shift 3

gate_flags=()
run_large="${JEPSEN_EXPANSION_LARGE:-0}"
for arg in "$@"; do
  case "$arg" in
    --smoke)
      gate_flags+=(--expansion-smoke)
      ;;
    --large)
      run_large=1
      ;;
    *)
      echo "Unknown flag: $arg (supported: --smoke, --large)" >&2
      exit 2
      ;;
  esac
done

if [[ ! "$candidate_digest" =~ ^[a-f0-9]{64}$ || ! -f "$candidate" || -e "$gate_output" ]]; then
  echo "Require an existing candidate, a lowercase SHA-256, and a fresh output directory." >&2
  exit 2
fi

mkdir -p "$gate_output"
gate_output="$(realpath "$gate_output")"
gate_failed=0

run_lane() {
  local topology="$1" mode="$2" scenario="$3"
  local lane="${1}-${2}-${3}" gate_result test_store
  mkdir "$gate_output/$lane"
  touch "$gate_output/$lane/start"
  if ! lein run test --workload expansion-gate --topology "$topology" --pools 2 \
    --expansion-mode "$mode" --expansion-scenario "$scenario" --concurrency 6 \
    --local-binary "$candidate" --candidate-sha256 "$candidate_digest" \
    --time-limit "${JEPSEN_EXPANSION_TIME_LIMIT:-24}" --rate 8 \
    --username "${JEPSEN_SSH_USER:-jepsen}" --ssh-private-key "${JEPSEN_SSH_KEY:?Set JEPSEN_SSH_KEY}" \
    --host-template "${JEPSEN_EXPANSION_HOST_TEMPLATE:-n%d}" --skip-os-setup \
    --faults "${JEPSEN_EXPANSION_FAULTS:-partition,kill,drive}" "${gate_flags[@]}" \
    2>&1 | tee "$gate_output/$lane/runner.log"; then
    gate_failed=1
  fi
  test_store="store/rustfs-${topology}-expansion-gate-${mode}-${scenario}/latest"
  gate_result="$test_store/results.edn"
  if [[ -s "$gate_result" && "$gate_result" -nt "$gate_output/$lane/start" ]]; then
    for evidence in results.edn history.edn history.txt timeline.html; do
      if [[ -f "$test_store/$evidence" ]]; then
        cp "$test_store/$evidence" "$gate_output/$lane/"
      fi
    done
  else
    echo "No fresh Jepsen checker result for $lane" | tee -a "$gate_output/$lane/runner.log" >&2
    gate_failed=1
  fi
}

compare_lanes() {
  local topology="$1" scenario="$2"
  if ! lein run -m rustfs.jepsen.expansion "$candidate_digest" "$scenario" \
    "$gate_output/$topology-hot-$scenario/results.edn" \
    "$gate_output/$topology-cold-$scenario/results.edn" \
    2>&1 | tee "$gate_output/$topology-$scenario-comparison.log"; then
    gate_failed=1
  fi
}

# Positive same-topology append matrix (including 1x1 + 1x1!) — hot + cold + equivalence
for gate_topology in 1x1 1x2 1x4 2x2 3x2; do
  run_lane "$gate_topology" hot append
  run_lane "$gate_topology" cold append
  compare_lanes "$gate_topology" append
done

# Positive variable-shape same-width append (1x4 + 2x2, both W=4 EC:2) — hot + cold + equivalence
run_lane 1x4 hot shape-1x4-2x2
run_lane 1x4 cold shape-1x4-2x2
compare_lanes 1x4 shape-1x4-2x2

# Positive direct API volumesSpec submit from old on-disk config (verifies persistence before restart)
run_lane 2x2 hot direct-append

# Negative strict uniform stripe width W & parity M rejections — hot + cold + equivalence
run_lane 1x1 hot snsd-mixed-width
run_lane 1x1 cold snsd-mixed-width
compare_lanes 1x1 snsd-mixed-width

for gate_scenario in mixed-width parity-capacity stripe-width-drift; do
  run_lane 2x4 hot "$gate_scenario"
  run_lane 2x4 cold "$gate_scenario"
  compare_lanes 2x4 "$gate_scenario"
done

for gate_scenario in parity-drift retained-ec-drift; do
  run_lane 3x2 hot "$gate_scenario"
  run_lane 3x2 cold "$gate_scenario"
  compare_lanes 3x2 "$gate_scenario"
done

# Hot expansion-window fault injection (peer commit drop, read-only config write, retry idempotency)
for fault_scenario in fault-peer-commit-drop fault-config-write-ro fault-retry-idempotency; do
  run_lane 3x2 hot "$fault_scenario"
done

# Optional large-cluster 8-node / multi-set lanes (4x2, 4x4, 4x8, 4x4 + 4x8 [1x16 + 2x16])
if [[ "$run_large" == "1" ]]; then
  for gate_topology in 4x2 4x4 4x8; do
    run_lane "$gate_topology" hot append
    run_lane "$gate_topology" cold append
    compare_lanes "$gate_topology" append
  done
  run_lane 4x4 hot multiset-4x4-4x8
  run_lane 4x4 cold multiset-4x4-4x8
  compare_lanes 4x4 multiset-4x4-4x8
  run_lane 4x4 hot direct-append
fi

# Cold fresh-start policy validation lanes
run_lane 1x4 cold startup-1x2
run_lane 1x4 cold startup-1x3
run_lane 2x2 cold startup-2x1
run_lane 3x2 cold startup-3x1
run_lane 3x2 cold startup-low-parity
run_lane 3x2 cold startup-zero-parity
exit "$gate_failed"
