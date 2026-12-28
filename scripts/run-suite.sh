#!/usr/bin/env bash
set -euo pipefail

# Execute a Jepsen workload suite (core, storage, enterprise, scanner, scanner-full, composite, upgrade, advanced, identity-encryption, or all)
# against a running topology.

TOPO="${1:-4x4}"
SUITE="${2:-core}"
TIME_LIMIT="${JEPSEN_TIME_LIMIT:-90}"
RATE="${JEPSEN_RATE:-10}"
FAULTS="${JEPSEN_FAULTS:-partition,kill,pause,packet,drive,drive-ro,asymmetric-partition}"
SSH_USER="${JEPSEN_SSH_USER:-jepsen}"
SSH_KEY="${JEPSEN_SSH_KEY:-$HOME/.ssh/id_ed25519}"
POOLS="${JEPSEN_POOLS:-1}"

if [[ "${TOPO}" == "4x4" || "${TOPO}" == "4x2" || "${TOPO}" == "4x1" ]]; then
  CONCURRENCY="${JEPSEN_CONCURRENCY:-8}"
elif [[ "${TOPO}" == "3x2" || "${TOPO}" == "3x1" ]]; then
  CONCURRENCY="${JEPSEN_CONCURRENCY:-6}"
elif [[ "${TOPO}" == "dual-3x2" ]]; then
  CONCURRENCY="${JEPSEN_CONCURRENCY:-12}"
else
  echo "Usage: $0 <4x4|3x2|4x2|3x1|4x1|dual-3x2> [core|storage|enterprise|scanner|scanner-full|composite|upgrade|advanced|identity-encryption|all]" >&2
  exit 1
fi

case "${SUITE}" in
  core|storage|enterprise|scanner|scanner-full|composite|upgrade|advanced|identity-encryption|all) ;;
  *)
    echo "Unknown suite '${SUITE}'. Expected one of: core, storage, enterprise, scanner, scanner-full, composite, upgrade, advanced, identity-encryption, all" >&2
    exit 1
    ;;
esac

if [[ "${SUITE}" == "composite" && "${POOLS}" -lt 2 ]]; then
  POOLS=2
fi

echo "==> Running Jepsen test-all suite=${SUITE} topology=${TOPO} pools=${POOLS} faults=${FAULTS}"
lein run test-all \
  --topology "${TOPO}" \
  --pools "${POOLS}" \
  --suite "${SUITE}" \
  --time-limit "${TIME_LIMIT}" \
  --concurrency "${CONCURRENCY}" \
  --rate "${RATE}" \
  --faults "${FAULTS}" \
  --username "${SSH_USER}" \
  --ssh-private-key "${SSH_KEY}"
