#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --help ]]; then
  echo "Usage: $0 [Jepsen test options, e.g. --username USER --ssh-private-key KEY --local-binary FILE]"
  echo "Use four disposable hosts. Each run deletes /var/lib/rustfs/data1 contents."
  exit 0
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."
mkdir -p store
out=$(mktemp -d "store/overwrite-matrix-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
latest=store/rustfs-4x1-unversioned-overwrite-recovery/latest
classpath=$(lein classpath)
echo "Evidence: $out"
echo "WARNING: Each run clears /var/lib/rustfs/data1 on all four test nodes."

failed=0
for fault in none kill pause partition drive; do
  dir="$out/$fault"
  mkdir "$dir"
  touch "$dir/start"
  echo "==> $fault"
  status=0
  lein run test --time-limit "${JEPSEN_TIME_LIMIT:-30}" --rate "${JEPSEN_RATE:-1}" \
    --request-timeout-ms "${JEPSEN_REQUEST_TIMEOUT_MS:-15000}" \
    --nemesis-interval "${JEPSEN_NEMESIS_INTERVAL:-3}" "$@" \
    --topology 4x1 --pools 1 --workload unversioned-overwrite-recovery \
    --concurrency 4 --test-count 1 --faults "$fault" 2>&1 | tee "$dir/runner.log" || status=$?
  echo "$status" > "$dir/exit-code"
  for file in results.edn history.edn; do
    if [[ -s "$latest/$file" && "$latest/$file" -nt "$dir/start" ]]; then
      cp "$latest/$file" "$dir/"
    fi
  done
  if java -Djava.awt.headless=true -cp "$classpath" clojure.main scripts/check-overwrite-recovery.clj "$dir" "$fault" \
      2>&1 | tee "$dir/check.log"; then
    echo "PASS $fault"
  else
    echo "FAIL $fault ($dir)" >&2
    failed=1
  fi
done
exit "$failed"
