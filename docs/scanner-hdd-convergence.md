# Slow disk and orphan payload convergence

This opt-in regression for [rustfs/rustfs#10746](https://github.com/rustfs/rustfs/issues/10746)
uses a disposable single-site cluster. A small test exercises the scanner
path. Reproducing the reported scale requires physical HDDs, 500,000 or more
seed objects and enough time for a full sweep and all replica reads.

## Run the paired test

Use four separate node addresses and a controller with an address reachable
by all nodes. The following example uses 10.66.1.254 on the controller. Start
the receiver in a separate terminal. It reads the RustFS OTLP HTTP protobuf
export using the Python 3 standard library.

```sh
python3 -u scripts/scanner-hdd-debt.py --bind 10.66.1.254 > /tmp/hdd-debt.jsonl
```

Append these options to the normal Jepsen test command. Use a fresh cluster
for each run. Add `--scanner-hdd-control` to the second run to omit just the
orphan shard. Keep the disk pressure, workload and SLA settings unchanged.

```sh
--workload scanner-hdd-convergence --topology 4x1 --concurrency 4 \
  --faults slow-disk --time-limit 42 --key-count 64 --rate 6 \
  --scanner-usage-wait-sec 55 --scanner-hdd-debt-log /tmp/hdd-debt.jsonl \
  --rustfs-env RUSTFS_OBS_METRIC_ENDPOINT=http://10.66.1.254:4318/v1/metrics \
  --rustfs-env RUSTFS_OBS_METRICS_EXPORT_ENABLED=true \
  --rustfs-env RUSTFS_OBS_METER_INTERVAL=1 \
  --rustfs-env RUSTFS_OBS_USE_STDOUT=false \
  --rustfs-env RUSTFS_OBS_LOG_STDOUT_ENABLED=true
```

## Interpret the evidence

* Seed healthy objects with the scanner disabled and write a separate
  `part.1` without `xl.meta` in the issue arm. Measure baseline PUT and GET.
  Allow the 30-second rename grace to elapse. Restart every process with
  scanning enabled and verify the change using process identities and status.
* Require a real slow drive interval with successful reads and writes, two
  scanner samples, a post-write publication fence and a matching restore.
  The fault is either cgroup throttling or a synchronous I/O pressure loop.
  The latter has no fixed bandwidth guarantee.
* Check the structured orphan decision for this bucket and read all four
  server logs for cache backup timeouts. Every endpoint must furnish a
  newer complete certificate in the same epoch, matching bucket incarnation,
  exact paginated inventory and matching payload hashes.
* Report scanner completion, failure debt and foreground SLA separately.
  A latency breach still fails the run when the scan completed. Compare
  against the control before attributing a latency change to the orphan.
* RustFS main at [8fcc17e](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/guards.rs#L318)
  exports `rustfs_scanner_bucket_failure_debt` via OTLP. Use one pool,
  one set, 4x1, distinct source IPs and synchronized clocks. The reader
  waits up to five seconds for a new point from the stable leader after
  replica verification. It checks the sample time, receipt time and set
  labels. Without the log option only a direct Admin debt field can count.
  Zero dirty buckets alone cannot establish zero debt. Missing evidence
  yields `unknown` unless an observed violation already fails the run.
