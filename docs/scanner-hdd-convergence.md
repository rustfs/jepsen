# Slow disk and orphan payload convergence

This opt-in regression for [rustfs/rustfs#10746](https://github.com/rustfs/rustfs/issues/10746)
runs on a disposable single-site cluster. For example, append these options to
the normal Jepsen test command.

```shell
--workload scanner-hdd-convergence --topology 4x1 --concurrency 4 \
  --faults slow-disk --time-limit 90 --key-count 256 --rate 16
```

The fixture writes at least four healthy objects and a separate orphan shard
with no metadata. It collects a baseline with no throttle, starts one slow disk
and samples the scanner leader around a foreground PUT/GET stream. The history
must show successful foreground traffic inside the actual slow-disk interval
and a matching restore. The fault mode is recorded as either cgroup throttling
or a synchronous I/O pressure loop. The latter has no fixed bandwidth guarantee.

After recovery each endpoint must provide a fresh usage certificate, an exact
paginated inventory and matching payload hashes for all acknowledged writes.
The run reads every node's server log for cache backup timeouts. Missing
evidence leaves the run inconclusive. The supplied latency thresholds apply
to this host and workload. Record any overrides with the test results.

The small fixture exercises the failure mechanism. Reproducing the reported
scale requires a separate HDD run with at least 500,000 seed objects and an
appropriate time budget for a full sweep and per-node payload verification.
