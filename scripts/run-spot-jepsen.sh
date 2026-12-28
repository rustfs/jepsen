#!/usr/bin/env bash
set -euo pipefail

# Ephemeral Spot Fleet Jepsen Certification Runner (Gate 3 — rustfs/backlog#3491)
#
# Consumes a Spot inventory JSON or plain-text nodes file produced by
# `rustfs-spot`, verifies independent-VM SSH connectivity (and distinct kernel
# boot_ids whenever `clock` / `clock-jump` nemeses are enabled), runs the
# requested Jepsen certification workloads into isolated fresh evidence dirs,
# exports standardized `jepsen-cert-verdict.json` (`schema_version: 1`), and
# ALWAYS executes `--teardown-cmd` in an `EXIT` trap (including on failure,
# SIGINT, or SIGTERM).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

INVENTORY=""
TOPOLOGY=""
POOLS=""
SUITE=""
WORKLOADS=""
FAULTS="partition,asymmetric-partition,kill,pause,packet,drive,clock,clock-jump"
TIME_LIMIT="${JEPSEN_TIME_LIMIT:-120}"
CONCURRENCY="${JEPSEN_CONCURRENCY:-}"
RATE="${JEPSEN_RATE:-10}"
NEMESIS_INTERVAL="${JEPSEN_NEMESIS_INTERVAL:-15}"
S3_PORT="${JEPSEN_S3_PORT:-9000}"
SSH_USER="${JEPSEN_SSH_USER:-}"
SSH_KEY="${JEPSEN_SSH_KEY:-}"
SSH_PORT="${JEPSEN_SSH_PORT:-}"
SSH_PORT_CLI_SET=false
LOCAL_BINARY="${JEPSEN_LOCAL_BINARY:-}"
UPGRADE_FROM_BINARY="${JEPSEN_UPGRADE_FROM_BINARY:-}"
CANDIDATE_VERSION="${JEPSEN_CANDIDATE_VERSION:-}"
SOURCE_SHA="${JEPSEN_SOURCE_SHA:-}"
PACKAGE_SHA256="${JEPSEN_PACKAGE_SHA256:-}"
OUTPUT_DIR="${JEPSEN_OUTPUT_DIR:-${REPO_ROOT}/spot-jepsen-evidence}"
VERDICT_OUT=""
TEARDOWN_CMD=""
LEIN_BIN="${LEIN_BIN:-lein}"
SKIP_CLOCK_ISOLATION_CHECK=false
CLOCK_ISOLATION_VERIFIED=false
DRY_RUN=false
TEARDOWN_EXECUTED=false

usage() {
  cat <<'EOF'
Usage: run-spot-jepsen.sh --inventory PATH [OPTIONS]

Run RustFS Jepsen Gate 3 certification workloads on an ephemeral independent-VM
Spot fleet, export `jepsen-cert-verdict.json` (schema_version: 1), and
unconditionally execute `--teardown-cmd` on exit.

Required:
  --inventory PATH              Spot inventory JSON or plain-text nodes file
                                (alias: --nodes-file PATH)

Cluster & Workload Options:
  --topology TOPO               RustFS topology (default: from inventory or 4x4)
  --pools N                     Erasure pool count (default: from inventory or 1)
  --workloads LIST              Comma-separated workload names (default:
                                register,append,conditional-cas,repl-delete-marker-chaos,rolling-upgrade-cas)
  --suite SUITE                 Alternative to --workloads (cert, core, storage, upgrade, advanced)
  --faults LIST                 Comma-separated nemesis faults
                                (default: partition,asymmetric-partition,kill,pause,packet,drive,clock,clock-jump)
  --time-limit SEC              Per-workload time limit in seconds (default: 120)
  --concurrency N               Jepsen client concurrency (default: derived from topology)
  --rate HZ                     Target client op rate in ops/sec (default: 10)
  --nemesis-interval SEC        Seconds between nemesis actions (default: 15)
  --s3-port PORT                RustFS S3 HTTP port (default: 9000)

Candidate & Metadata Options:
  --local-binary PATH           Path to candidate Linux rustfs binary
  --upgrade-from-binary PATH    Baseline Linux rustfs binary for rolling-upgrade-cas
  --candidate-version VER       Candidate version recorded in cert verdict JSON
  --source-sha SHA              Candidate Git SHA recorded in cert verdict JSON
  --package-sha256 SHA256       Candidate SHA-256 digest recorded in cert verdict JSON

SSH & Evidence Options:
  --ssh-user USER               SSH username (default: from inventory or jepsen)
  --ssh-key PATH                SSH private key path (default: from inventory or ~/.ssh/id_ed25519)
  --ssh-port PORT               Uniform SSH port forwarded to SSH preflight & Jepsen
                                (default: from inventory or 22; heterogeneous per-node ports fail closed)
  --output-dir DIR              Directory for logs, isolated run copies, and cert verdict
                                (default: ./spot-jepsen-evidence)
  --verdict-out PATH            Path to jepsen-cert-verdict.json
                                (default: <output-dir>/jepsen-cert-verdict.json)
  --lein-bin PATH               Path to lein executable (default: lein)

Lifecycle & Safety Options:
  --teardown-cmd CMD            Shell command executed unconditionally in trap EXIT
                                (e.g., "rustfs-spot destroy --run-id ...")
  --skip-clock-isolation-check  Skip remote /proc/sys/kernel/random/boot_id uniqueness check
                                (withholds --independent-vm-clock-faults from cert-verdict)
  --dry-run                     Validate inventory and print planned commands without
                                SSHing, invoking Jepsen, or running destructive teardown
  -h, --help                    Show this help message and exit
EOF
}

require_arg() {
  if [[ $# -lt 2 || -z "$2" ]]; then
    echo "Error: option '$1' requires a non-empty value." >&2
    exit 2
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --inventory|--nodes-file)
      require_arg "$@"
      INVENTORY="$2"
      shift 2
      ;;
    --topology)
      require_arg "$@"
      TOPOLOGY="$2"
      shift 2
      ;;
    --pools)
      require_arg "$@"
      POOLS="$2"
      shift 2
      ;;
    --suite)
      require_arg "$@"
      SUITE="$2"
      shift 2
      ;;
    --workloads)
      require_arg "$@"
      WORKLOADS="$2"
      shift 2
      ;;
    --faults)
      require_arg "$@"
      FAULTS="$2"
      shift 2
      ;;
    --time-limit)
      require_arg "$@"
      TIME_LIMIT="$2"
      shift 2
      ;;
    --concurrency)
      require_arg "$@"
      CONCURRENCY="$2"
      shift 2
      ;;
    --rate)
      require_arg "$@"
      RATE="$2"
      shift 2
      ;;
    --nemesis-interval)
      require_arg "$@"
      NEMESIS_INTERVAL="$2"
      shift 2
      ;;
    --s3-port)
      require_arg "$@"
      S3_PORT="$2"
      shift 2
      ;;
    --ssh-user)
      require_arg "$@"
      SSH_USER="$2"
      shift 2
      ;;
    --ssh-key)
      require_arg "$@"
      SSH_KEY="$2"
      shift 2
      ;;
    --ssh-port)
      require_arg "$@"
      SSH_PORT="$2"
      SSH_PORT_CLI_SET=true
      shift 2
      ;;
    --local-binary)
      require_arg "$@"
      LOCAL_BINARY="$2"
      shift 2
      ;;
    --upgrade-from-binary)
      require_arg "$@"
      UPGRADE_FROM_BINARY="$2"
      shift 2
      ;;
    --candidate-version)
      require_arg "$@"
      CANDIDATE_VERSION="$2"
      shift 2
      ;;
    --source-sha)
      require_arg "$@"
      SOURCE_SHA="$2"
      shift 2
      ;;
    --package-sha256)
      require_arg "$@"
      PACKAGE_SHA256="$2"
      shift 2
      ;;
    --output-dir)
      require_arg "$@"
      OUTPUT_DIR="$2"
      shift 2
      ;;
    --verdict-out)
      require_arg "$@"
      VERDICT_OUT="$2"
      shift 2
      ;;
    --lein-bin)
      require_arg "$@"
      LEIN_BIN="$2"
      shift 2
      ;;
    --teardown-cmd)
      require_arg "$@"
      TEARDOWN_CMD="$2"
      shift 2
      ;;
    --skip-clock-isolation-check)
      SKIP_CLOCK_ISOLATION_CHECK=true
      shift
      ;;
    --dry-run)
      DRY_RUN=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Error: unknown argument '$1'" >&2
      usage >&2
      exit 2
      ;;
  esac
done

cleanup() {
  local exit_code=$?
  trap - EXIT INT TERM
  if [[ -n "${TEARDOWN_CMD}" && "${TEARDOWN_EXECUTED}" == false ]]; then
    TEARDOWN_EXECUTED=true
    if [[ "${DRY_RUN}" == true ]]; then
      echo "==> [DRY-RUN] EXIT trap would execute teardown: ${TEARDOWN_CMD}"
    else
      echo "==> Running Spot cluster teardown command (exit_code=${exit_code}): ${TEARDOWN_CMD}" >&2
      set +e
      bash -c "${TEARDOWN_CMD}"
      local td_rc=$?
      set -e
      if [[ "${td_rc}" -ne 0 ]]; then
        echo "ERROR: Spot cluster teardown command failed with exit code ${td_rc}!" >&2
        if [[ "${exit_code}" -eq 0 ]]; then
          exit_code="${td_rc}"
        fi
      fi
    fi
  fi
  exit "${exit_code}"
}

# Register unconditional teardown trap immediately after CLI parsing so even
# validation or SSH preflight failures tear down ephemeral Spot fleets.
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ -z "${INVENTORY}" ]]; then
  echo "Error: --inventory PATH (or --nodes-file PATH) is required." >&2
  usage >&2
  exit 2
fi

if [[ ! -f "${INVENTORY}" ]]; then
  echo "Error: inventory file not found: ${INVENTORY}" >&2
  exit 2
fi

# Parse Spot inventory (JSON or plain-text nodes file) via python3.
# Fails closed if heterogeneous per-node ssh_port values are encountered, since
# Jepsen's SSH conn-spec supports a single uniform SSH port per cluster.
PARSED_OUTPUT="$(python3 - "${INVENTORY}" <<'PYEOF'
import json
import sys
from pathlib import Path

inv_path = Path(sys.argv[1])
raw = inv_path.read_text(encoding="utf-8").strip()
if not raw:
    sys.stderr.write(f"Inventory file is empty: {inv_path}\n")
    sys.exit(2)

nodes = []
node_ports = []
meta = {
    "ssh_user": "",
    "ssh_key": "",
    "ssh_port": "",
    "topology": "",
    "pools": "",
}

def extract_host(item):
    if isinstance(item, str):
        return item.strip()
    if isinstance(item, dict):
        for k in ("ssh_host", "host", "hostname", "public_ip", "private_ip", "ip", "address", "name"):
            v = item.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
    return ""

def parse_port(val, ctx):
    try:
        p = int(str(val).strip())
        if not (1 <= p <= 65535):
            raise ValueError("out of range")
        return p
    except Exception:
        sys.stderr.write(f"Invalid ssh_port '{val}' in {ctx}\n")
        sys.exit(2)

try:
    doc = json.loads(raw)
except json.JSONDecodeError:
    for line in raw.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        nodes.append(s.split()[0])
else:
    if isinstance(doc, list):
        items = doc
    elif isinstance(doc, dict):
        for k, target in (
            ("ssh_user", "ssh_user"),
            ("username", "ssh_user"),
            ("ssh_key", "ssh_key"),
            ("ssh_private_key", "ssh_key"),
            ("topology", "topology"),
            ("pools", "pools"),
        ):
            v = doc.get(k)
            if v is not None and str(v).strip():
                meta[target] = str(v).strip()
        if doc.get("ssh_port") is not None and str(doc.get("ssh_port")).strip():
            meta["ssh_port"] = str(parse_port(doc.get("ssh_port"), "inventory top-level"))
        items = None
        for key in ("nodes", "instances", "hosts", "cluster_nodes"):
            if isinstance(doc.get(key), list):
                items = doc[key]
                break
        if items is None:
            sys.stderr.write("JSON inventory must contain a list or a 'nodes'/'instances'/'hosts' array.\n")
            sys.exit(2)
    else:
        sys.stderr.write("Unsupported JSON inventory root type.\n")
        sys.exit(2)

    for idx, item in enumerate(items):
        h = extract_host(item)
        if h:
            nodes.append(h)
        if isinstance(item, dict):
            if not meta["ssh_user"] and isinstance(item.get("ssh_user"), str):
                meta["ssh_user"] = item["ssh_user"].strip()
            if not meta["ssh_key"] and isinstance(item.get("ssh_key"), str):
                meta["ssh_key"] = item["ssh_key"].strip()
            if item.get("ssh_port") is not None and str(item.get("ssh_port")).strip():
                node_ports.append(parse_port(item.get("ssh_port"), f"node[{idx}] ({h or 'unknown'})"))

if not nodes:
    sys.stderr.write(f"No nodes found in inventory: {inv_path}\n")
    sys.exit(2)

distinct_node_ports = sorted(set(node_ports))
if len(distinct_node_ports) > 1:
    sys.stderr.write(
        f"Error: heterogeneous per-node ssh_port values {distinct_node_ports} are not supported by Jepsen; "
        "configure a single uniform SSH port across all Spot nodes.\n"
    )
    sys.exit(2)

if len(distinct_node_ports) == 1:
    np = str(distinct_node_ports[0])
    if meta["ssh_port"] and meta["ssh_port"] != np:
        sys.stderr.write(
            f"Error: top-level ssh_port ({meta['ssh_port']}) conflicts with per-node ssh_port ({np}).\n"
        )
        sys.exit(2)
    meta["ssh_port"] = np

print(f"META_SSH_USER={meta['ssh_user']}")
print(f"META_SSH_KEY={meta['ssh_key']}")
print(f"META_SSH_PORT={meta['ssh_port']}")
print(f"META_TOPOLOGY={meta['topology']}")
print(f"META_POOLS={meta['pools']}")
for n in nodes:
    print(f"NODE={n}")
PYEOF
)"

NODES=()
while IFS= read -r line; do
  case "${line}" in
    META_SSH_USER=*)
      if [[ -z "${SSH_USER}" && -n "${line#META_SSH_USER=}" ]]; then
        SSH_USER="${line#META_SSH_USER=}"
      fi
      ;;
    META_SSH_KEY=*)
      if [[ -z "${SSH_KEY}" && -n "${line#META_SSH_KEY=}" ]]; then
        SSH_KEY="${line#META_SSH_KEY=}"
      fi
      ;;
    META_SSH_PORT=*)
      if [[ "${SSH_PORT_CLI_SET}" == false && -z "${SSH_PORT}" && -n "${line#META_SSH_PORT=}" ]]; then
        SSH_PORT="${line#META_SSH_PORT=}"
      fi
      ;;
    META_TOPOLOGY=*)
      if [[ -z "${TOPOLOGY}" && -n "${line#META_TOPOLOGY=}" ]]; then
        TOPOLOGY="${line#META_TOPOLOGY=}"
      fi
      ;;
    META_POOLS=*)
      if [[ -z "${POOLS}" && -n "${line#META_POOLS=}" ]]; then
        POOLS="${line#META_POOLS=}"
      fi
      ;;
    NODE=*)
      NODES+=("${line#NODE=}")
      ;;
  esac
done <<< "${PARSED_OUTPUT}"

TOPOLOGY="${TOPOLOGY:-4x4}"
POOLS="${POOLS:-1}"
SSH_USER="${SSH_USER:-jepsen}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/id_ed25519}"
SSH_PORT="${SSH_PORT:-22}"
VERDICT_OUT="${VERDICT_OUT:-${OUTPUT_DIR}/jepsen-cert-verdict.json}"

if [[ ! "${SSH_PORT}" =~ ^[0-9]+$ ]] || (( SSH_PORT < 1 || SSH_PORT > 65535 )); then
  echo "Error: --ssh-port must be an integer between 1 and 65535 (got '${SSH_PORT}')." >&2
  exit 2
fi

if [[ -z "${CONCURRENCY}" ]]; then
  case "${TOPOLOGY}" in
    3x1|3x2) CONCURRENCY=6 ;;
    dual-3x2) CONCURRENCY=12 ;;
    *) CONCURRENCY=8 ;;
  esac
fi

# Resolve workload list from --workloads or --suite (default Gate 3 cert suite).
WORKLOAD_LIST=()
if [[ -n "${WORKLOADS}" ]]; then
  IFS=',' read -r -a WORKLOAD_LIST <<< "${WORKLOADS}"
elif [[ -n "${SUITE}" ]]; then
  case "${SUITE}" in
    cert)
      WORKLOAD_LIST=(register append conditional-cas repl-delete-marker-chaos rolling-upgrade-cas)
      ;;
    core)
      WORKLOAD_LIST=(register append versioned multipart list)
      ;;
    storage)
      WORKLOAD_LIST=(
        crash-recovery
        bitrot-heal
        batch-delete
        dlock-cache-coherence
        bucket-lifecycle
        hdd-slow-disk
        unversioned-overwrite-recovery
      )
      ;;
    upgrade)
      WORKLOAD_LIST=(rolling-upgrade-rollback rolling-upgrade-cas)
      ;;
    advanced)
      WORKLOAD_LIST=(
        rolling-upgrade-rollback
        rolling-upgrade-cas
        conditional-cas
        repl-delete-marker-chaos
        cross-pool-lock-and-dual-commit
        ec1-rejoin-and-double-fault
        donor-shard-provenance
        quota-v2-sharded-chaos
        slow-lock-rpc-h2-chaos
        s3-tables-rename-chaos
        versioned-site-repl-bulk-purge
        worm-adversarial-chaos
        fresh-cluster-mrf-no-legacy-storm
        bulk-delete-windowed-s3c1307
      )
      ;;
    *)
      echo "Error: unsupported --suite '${SUITE}' for run-spot-jepsen.sh (use cert, core, storage, upgrade, advanced, or pass --workloads)." >&2
      exit 2
      ;;
  esac
else
  WORKLOAD_LIST=(register append conditional-cas repl-delete-marker-chaos rolling-upgrade-cas)
fi

CLOCK_FAULTS_REQUESTED=false
if [[ ",${FAULTS}," == *",clock,"* || ",${FAULTS}," == *",clock-jump,"* ]]; then
  CLOCK_FAULTS_REQUESTED=true
fi

echo "==> Spot Jepsen Gate 3 Plan:"
echo "    Inventory:   ${INVENTORY} (${#NODES[@]} nodes: ${NODES[*]})"
echo "    Topology:    ${TOPOLOGY} (pools=${POOLS}, concurrency=${CONCURRENCY})"
echo "    Workloads:   ${WORKLOAD_LIST[*]}"
echo "    Faults:      ${FAULTS} (clock_requested=${CLOCK_FAULTS_REQUESTED}, skip_isolation_check=${SKIP_CLOCK_ISOLATION_CHECK})"
echo "    SSH:         ${SSH_USER}@<node>:${SSH_PORT} (key=${SSH_KEY})"
echo "    Verdict Out: ${VERDICT_OUT}"
if [[ -n "${TEARDOWN_CMD}" ]]; then
  echo "    Teardown:    ${TEARDOWN_CMD}"
fi

SSH_OPTS=(
  -n
  -o BatchMode=yes
  -o StrictHostKeyChecking=accept-new
  -o ConnectTimeout=5
  -p "${SSH_PORT}"
  -i "${SSH_KEY}"
)

verify_spot_fleet_ssh() {
  local boot_ids=()
  local host boot_id
  for host in "${NODES[@]}"; do
    echo "==> Verifying SSH + sudo + VM boot_id on ${host}:${SSH_PORT}"
    boot_id="$(ssh "${SSH_OPTS[@]}" "${SSH_USER}@${host}" \
      'sudo -n true && cat /proc/sys/kernel/random/boot_id')"
    if [[ -z "${boot_id}" ]]; then
      echo "ERROR: failed to read kernel boot_id from ${host}" >&2
      return 1
    fi
    echo "    ${host}: ssh=ok sudo=ok boot_id=${boot_id}"
    boot_ids+=("${boot_id}")
  done

  if [[ "${CLOCK_FAULTS_REQUESTED}" == true && "${SKIP_CLOCK_ISOLATION_CHECK}" == false ]]; then
    local unique_boots
    unique_boots="$(printf '%s\n' "${boot_ids[@]}" | sort -u | wc -l | tr -d ' ')"
    if [[ "${#NODES[@]}" -gt 1 && "${unique_boots}" -lt "${#NODES[@]}" ]]; then
      echo "ERROR: clock/clock-jump faults require independent VMs, but only ${unique_boots}/${#NODES[@]} distinct kernel boot_ids were observed!" >&2
      return 1
    fi
    CLOCK_ISOLATION_VERIFIED=true
    echo "==> Independent-VM kernel isolation verified (${unique_boots}/${#NODES[@]} distinct boot_ids)."
  elif [[ "${CLOCK_FAULTS_REQUESTED}" == true && "${SKIP_CLOCK_ISOLATION_CHECK}" == true ]]; then
    echo "WARN: --skip-clock-isolation-check was set; --independent-vm-clock-faults will NOT be asserted in cert verdict." >&2
  fi
}

build_workload_faults() {
  local wl="$1"
  local wf="${FAULTS}"
  if [[ "${wl}" == "rolling-upgrade-cas" || "${wl}" == "rolling-upgrade-rollback" ]]; then
    if [[ ",${wf}," != *",rolling-upgrade,"* ]]; then
      if [[ -z "${wf}" || "${wf}" == "none" ]]; then
        wf="rolling-upgrade"
      else
        wf="${wf},rolling-upgrade"
      fi
    fi
  fi
  printf '%s' "${wf}"
}

list_timestamp_dirs() {
  local dir="$1"
  if [[ -d "${dir}" ]]; then
    find "${dir}" -mindepth 1 -maxdepth 1 -type d ! -name 'latest' -exec basename {} \; | LC_ALL=C sort
  fi
}

if [[ "${DRY_RUN}" == true ]]; then
  if [[ "${CLOCK_FAULTS_REQUESTED}" == true && "${SKIP_CLOCK_ISOLATION_CHECK}" == true ]]; then
    echo "==> [DRY-RUN] Clock isolation check skipped (--skip-clock-isolation-check); --independent-vm-clock-faults will be withheld."
  else
    echo "==> [DRY-RUN] Would verify SSH connectivity (port=${SSH_PORT}) and distinct boot_ids across: ${NODES[*]}"
  fi
  for wl in "${WORKLOAD_LIST[@]}"; do
    wf="$(build_workload_faults "${wl}")"
    cmd=(
      "${LEIN_BIN}" run test
      --topology "${TOPOLOGY}"
      --pools "${POOLS}"
      --workload "${wl}"
      --time-limit "${TIME_LIMIT}"
      --concurrency "${CONCURRENCY}"
      --rate "${RATE}"
      --nemesis-interval "${NEMESIS_INTERVAL}"
      --s3-port "${S3_PORT}"
      --ssh-port "${SSH_PORT}"
      --faults "${wf}"
      --username "${SSH_USER}"
      --ssh-private-key "${SSH_KEY}"
      --skip-os-setup
    )
    for host in "${NODES[@]}"; do
      cmd+=(--node "${host}")
    done
    [[ -n "${LOCAL_BINARY}" ]] && cmd+=(--local-binary "${LOCAL_BINARY}")
    if [[ -n "${UPGRADE_FROM_BINARY}" && ( "${wl}" == "rolling-upgrade-cas" || "${wl}" == "rolling-upgrade-rollback" ) ]]; then
      cmd+=(--upgrade-from-binary "${UPGRADE_FROM_BINARY}")
    fi
    echo "==> [DRY-RUN] Would execute: ${cmd[*]}"
  done
  expected_csv="$(IFS=','; echo "${WORKLOAD_LIST[*]}")"
  verdict_cmd=(
    "${LEIN_BIN}" run cert-verdict
    --input "${OUTPUT_DIR}/runs"
    --expected-workloads "${expected_csv}"
    --output "${VERDICT_OUT}"
    --strict-exit
  )
  [[ -n "${CANDIDATE_VERSION}" ]] && verdict_cmd+=(--version "${CANDIDATE_VERSION}")
  [[ -n "${SOURCE_SHA}" ]] && verdict_cmd+=(--source-sha "${SOURCE_SHA}")
  [[ -n "${PACKAGE_SHA256}" ]] && verdict_cmd+=(--package-sha256 "${PACKAGE_SHA256}")
  if [[ "${CLOCK_FAULTS_REQUESTED}" == true && "${SKIP_CLOCK_ISOLATION_CHECK}" == false ]]; then
    verdict_cmd+=(--independent-vm-clock-faults)
  else
    verdict_cmd+=(--no-independent-vm-clock-faults)
  fi
  echo "==> [DRY-RUN] Would export verdict: ${verdict_cmd[*]}"
  exit 0
fi

RUNS_DIR="${OUTPUT_DIR}/runs"
rm -rf "${RUNS_DIR}"
mkdir -p "${OUTPUT_DIR}/logs" "${RUNS_DIR}"
verify_spot_fleet_ssh

cd "${REPO_ROOT}"
RUN_FAILURES=0
COLLECTED_INPUTS=()
FAILED_WORKLOAD_ARGS=()

for wl in "${WORKLOAD_LIST[@]}"; do
  wf="$(build_workload_faults "${wl}")"
  log_file="${OUTPUT_DIR}/logs/${wl}.log"
  wl_store_dir="${REPO_ROOT}/store/rustfs-${TOPOLOGY}-${wl}"

  # Snapshot existing timestamped runs before invoking Jepsen so stale pre-existing
  # latest/results.edn directories can NEVER be consumed as fresh evidence.
  pre_runs="$(list_timestamp_dirs "${wl_store_dir}")"

  cmd=(
    "${LEIN_BIN}" run test
    --topology "${TOPOLOGY}"
    --pools "${POOLS}"
    --workload "${wl}"
    --time-limit "${TIME_LIMIT}"
    --concurrency "${CONCURRENCY}"
    --rate "${RATE}"
    --nemesis-interval "${NEMESIS_INTERVAL}"
    --s3-port "${S3_PORT}"
    --ssh-port "${SSH_PORT}"
    --faults "${wf}"
    --username "${SSH_USER}"
    --ssh-private-key "${SSH_KEY}"
    --skip-os-setup
  )
  for host in "${NODES[@]}"; do
    cmd+=(--node "${host}")
  done
  [[ -n "${LOCAL_BINARY}" ]] && cmd+=(--local-binary "${LOCAL_BINARY}")
  if [[ -n "${UPGRADE_FROM_BINARY}" && ( "${wl}" == "rolling-upgrade-cas" || "${wl}" == "rolling-upgrade-rollback" ) ]]; then
    cmd+=(--upgrade-from-binary "${UPGRADE_FROM_BINARY}")
  fi

  echo "==> Executing Jepsen workload '${wl}' (faults=${wf}, ssh_port=${SSH_PORT}, log=${log_file})"
  set +e
  "${cmd[@]}" >"${log_file}" 2>&1
  wl_rc=$?
  set -e

  post_runs="$(list_timestamp_dirs "${wl_store_dir}")"
  fresh_run_name="$(LC_ALL=C comm -13 <(printf '%s\n' "${pre_runs}" | sed '/^$/d') <(printf '%s\n' "${post_runs}" | sed '/^$/d') | tail -n 1 || true)"

  if [[ -n "${fresh_run_name}" && -d "${wl_store_dir}/${fresh_run_name}" ]]; then
    dest_dir="${RUNS_DIR}/rustfs-${TOPOLOGY}-${wl}/${fresh_run_name}"
    mkdir -p "$(dirname "${dest_dir}")"
    cp -R "${wl_store_dir}/${fresh_run_name}" "${dest_dir}"
    COLLECTED_INPUTS+=(--input "${dest_dir}")
  else
    echo "WARN: Workload '${wl}' produced no fresh run directory under ${wl_store_dir}" >&2
    if [[ "${wl_rc}" -eq 0 ]]; then
      RUN_FAILURES=$((RUN_FAILURES + 1))
      FAILED_WORKLOAD_ARGS+=(--failed-workload "${wl}:missing-fresh-results")
    fi
  fi

  if [[ "${wl_rc}" -ne 0 ]]; then
    echo "WARN: Jepsen workload '${wl}' exited with code ${wl_rc} (see ${log_file})" >&2
    RUN_FAILURES=$((RUN_FAILURES + 1))
    FAILED_WORKLOAD_ARGS+=(--failed-workload "${wl}:${wl_rc}")
  fi
done

expected_csv="$(IFS=','; echo "${WORKLOAD_LIST[*]}")"
verdict_cmd=(
  "${LEIN_BIN}" run cert-verdict
  --expected-workloads "${expected_csv}"
  --output "${VERDICT_OUT}"
  --strict-exit
)
if [[ "${#COLLECTED_INPUTS[@]}" -gt 0 ]]; then
  verdict_cmd+=("${COLLECTED_INPUTS[@]}")
fi
if [[ "${#FAILED_WORKLOAD_ARGS[@]}" -gt 0 ]]; then
  verdict_cmd+=("${FAILED_WORKLOAD_ARGS[@]}")
fi
[[ -n "${CANDIDATE_VERSION}" ]] && verdict_cmd+=(--version "${CANDIDATE_VERSION}")
[[ -n "${SOURCE_SHA}" ]] && verdict_cmd+=(--source-sha "${SOURCE_SHA}")
[[ -n "${PACKAGE_SHA256}" ]] && verdict_cmd+=(--package-sha256 "${PACKAGE_SHA256}")
if [[ "${CLOCK_ISOLATION_VERIFIED}" == true ]]; then
  verdict_cmd+=(--independent-vm-clock-faults)
else
  verdict_cmd+=(--no-independent-vm-clock-faults)
fi

echo "==> Exporting Gate 3 certification verdict to ${VERDICT_OUT}"
set +e
"${verdict_cmd[@]}"
VERDICT_RC=$?
set -e

if [[ "${VERDICT_RC}" -ne 0 ]]; then
  echo "Gate 3 certification verdict did NOT pass (exit=${VERDICT_RC}, see ${VERDICT_OUT})." >&2
  exit "${VERDICT_RC}"
fi

if [[ "${RUN_FAILURES}" -gt 0 ]]; then
  echo "Gate 3 encountered ${RUN_FAILURES} non-zero workload runner exit(s)." >&2
  exit 1
fi

echo "==> Gate 3 Spot Jepsen certification PASSED: ${VERDICT_OUT}"
