# Idle-drive and multipart memory controls

Use disposable Linux Jepsen nodes. Database setup clears their data.
Both controls require `--faults none` so an injected drive outage or a
planned process restart cannot explain the reported result. Use at least
one worker per node.

## Idle-drive health

```sh
lein run test -w idle-drive-health --topology 1x1 --concurrency 1 \
  --faults none --time-limit 360
```

[Issue #9365](https://github.com/rustfs/rustfs/issues/9365) reported
multi-second commits and faulty drives on a lightly loaded node. This
control waits for the configured time limit, at least 20 seconds, without
issuing S3 requests. It compares storage information and a marker GET
before and after the quiet window on each node. A successful summary must
show all configured drives online, zero offline and zero unknown. Missing
counters or cached or failed probe observations cannot certify health.
The control then times an overwrite and reads it from each node. Commit
latency is reported separately from visibility and request failures.

## Multipart memory bound

```sh
lein run test -w multipart-memory-bound --topology 1x4 --concurrency 5 \
  --multipart-part-bytes 10485760 --rate 5 --faults none --time-limit 300
```

This uses the five workers and 10 MiB part size reported in
[#8271](https://github.com/rustfs/rustfs/issues/8271). Each cycle completes
a multipart upload, verifies the bytes, deletes and checks absence, then
aborts another upload and checks the prefix for residual sessions. The
time limit controls the load phase. Review actual worker participation,
completed cycles and elapsed load time in the result. Short controls cannot
exclude long-term growth.

The checker records per-node Linux VmRSS in KiB before load, during a
sample upload, after the timed cycles drain, and after a separate 20-second
quiet window. Each process must retain its PID and start time. The final
RSS must stay within the baseline plus the larger of 50% or 128 MiB,
the regression threshold proposed in Jepsen #21. This is a retained-memory
check. It does not measure continuous peak RSS or reproduce the separate
list/PUT/bulk-delete workload of [#9145](https://github.com/rustfs/rustfs/issues/9145)
or the comparison benchmark in [#9413](https://github.com/rustfs/rustfs/issues/9413).
