# [Scanner retry after a local checkpoint conflict](https://github.com/rustfs/rustfs/issues/9934)

```shell
--workload scanner-local-checkpoint-retry --topology 4x1 --concurrency 4 \
  --faults slow-disk --time-limit 180 --key-count 1536 --rate 20
```

The workload adds concurrent writes and storage pressure. The scanner must
actually emit the local worker's `checkpoint_retry_requeued` event for the
fixture bucket. The release binary can finish without taking that branch.
Such a run is inconclusive even when all counters are green. Every endpoint
needs a fresh certificate, a matching full listing and zero pending debt.
Every node's run log is checked for hard scan failures and exhausted retries.
The [checkpoint evidence requirements](local-checkpoint-retry.md) describe
how to correlate bucket plans and set coverage with a local requeue.

The independent [replacement regression](replacement-delete.md) runs separately.
