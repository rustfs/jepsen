# Hard quota v1

The `quota` workload covers [delete credit under churn](https://github.com/rustfs/rustfs/issues/9425) and [concurrent PUT timeouts](https://github.com/rustfs/rustfs/issues/9690). Use a fresh fixture bucket for each run. The churn phase deletes its own keys. The two companion buckets use the suffixes `-burst` and `-control` for short names.

Append these arguments to the normal four-node Jepsen test command, keeping the runner's binary and node settings.

```sh
--workload quota --topology 4x1 --concurrency 8 --rate 3 --time-limit 24 \
  --request-timeout-ms 15000 --bucket quota-control-run --faults none
```

Repeat with a fresh bucket and `--faults kill --nemesis-interval 5`. The time limit applies to churn. The checks below run after recovery.

## Reading the evidence

- **Fault coverage.** A kill campaign needs a confirmed kill, a successful mutation that starts and completes while a node is down, a restart receipt covering every victim and a later all-nodes-ready receipt before verification. Missing evidence makes the campaign inconclusive. The two eight-write bursts run after recovery.
- **Delete credit.** After cleanup, the client writes a 3,072-byte object under the default 4,096-byte hard limit, confirms its size, deletes it, then records a fresh empty LIST from every configured endpoint. Only then does it issue the distinct 3,072-byte refill. A definite HTTP 400 quota denial at that point is `:quota-delete-credit-delayed` and fails the run even when reconciliation later admits the write. The initial cleanup and controlled delete have separate results.
- **Recovery time.** Each stage has its own 40-second observation window, measured from the first PUT invocation through completion of the last PUT. Only definite quota denials are retried, with another empty LIST before each request. A late success cannot establish recovery inside the window. Repeated explicit refusals through the deadline are reported separately as `:quota-delete-did-not-free-bytes`. A timeout or incomplete observation cannot establish a permanent leak. Older histories without the per-node empty LIST receipts cannot prove the controlled deletion.
- **Concurrent admissions.** Each arm starts with an independently confirmed empty bucket and a retained 64-byte seed. The client records any cold-ledger SlowDown responses separately. Eight distinct 64-byte writes then run without retries, two through each of the four coordinators. Successful checks require overlap across coordinators and matching inventories of nine objects totaling 576 bytes. A quota-specific lock-timeout finding needs a successful unlimited control and a 503 carrying `namespace_lock_timeout` in the quota arm. Other 503 causes remain visible in the evidence.
- **Final verification.** Each bucket needs one successful check per configured endpoint. The client checks hard limit, reservation protocol and measured usage for limited buckets. The unlimited control requires an explicit null quota. Missing or duplicate receipts cannot stand in for another endpoint.

The report separates `:delete-credit`, `:unlimited-control`, `:concurrent-puts` and `:kill-evidence`. A successful eventual refill leaves any independently established delayed-credit failure in the result.
