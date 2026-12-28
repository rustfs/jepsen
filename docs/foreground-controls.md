# Small PUT and concurrent LIST controls

Run on isolated disposable Jepsen nodes. The standard database setup
clears existing data. Each workload has a fixed number of requests and
requires one pool and `--faults none`. The request plan uses key count
and worker count, independent of the generic rate and time-limit flags.

```sh
lein run test -w ec1-small-put --topology 3x1 --concurrency 6 \
  --key-count 24 --faults none --request-timeout-ms 5000
lein run test -w concurrent-list-ready --topology 4x1 --concurrency 12 \
  --key-count 8 --faults none --request-timeout-ms 5000
```

## Small PUT

[Issue #9329](https://github.com/rustfs/rustfs/issues/9329) reported
intermittent namespace lock timeouts during ordinary 4 KiB PUTs on three
EC:1 nodes. This control requires all three storage summaries to confirm
the geometry. Three to sixteen workers issue one PUT per distinct key, up
to 128 keys, in batches no larger than the worker count. The checker
requires overlapping PUTs and compares the final listing and byte hashes
on all nodes. The bounded run cannot exclude a rare failure over hours.

## Concurrent LIST with readiness probes

[Issue #9028](https://github.com/rustfs/rustfs/issues/9028) reported
SlowDownRead and readiness timeouts as Flink listed checkpoint state.
This smaller control uses 8–16 workers on four nodes (4x1 or 4x4).
In each of four rounds, four workers request `/health/ready` once per
node. The remaining workers issue ListObjects V1 with the same seeded
prefix and delimiter. Every reply must list the exact ordered keys.
The checker uses measured client call intervals to require a readiness
probe on each node overlapping a concurrent LIST on that node. Missing
overlap leaves the result inconclusive.

Both controls check each endpoint before and after the batches. A failed
request, timeout or incorrect response fails the test. SDK requests allow
at least eight seconds to capture the reported five-second 503 responses.
Readiness uses the configured request timeout. The report includes observed
overlap and maximum latency, and records the server's error cause on
failed S3 requests when supplied.
