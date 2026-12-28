# Local scanner checkpoint retry

The opt-in `scanner-local-checkpoint-retry` workload follows
[RustFS #9934](https://github.com/rustfs/rustfs/issues/9934). It observes
the original RustFS binary on a disposable multi-node cluster. A slow
drive increases contention. It cannot guarantee a CAS conflict.

```sh
lein run test --workload scanner-local-checkpoint-retry \
  --nodes n1,n2,n3,n4 --topology 4x1 --faults slow-disk \
  --key-count 1536 --concurrency 4 --time-limit 90 --rate 8 \
  --scanner-usage-wait-sec 100 --request-timeout-ms 15000
```

The source references below use RustFS
[`8fcc17e`](https://github.com/rustfs/rustfs/tree/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43).

* [The checkpoint producer](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_folder.rs#L1788-L1840)
  normally requires at least 1,024 objects and a minimum five-second interval,
  or a 60-second interval. The workload seeds at least 1,536 small objects
  and sets the scanner disk I/O budget to 300 IOPS.
* [The coordinator](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/io_cache.rs#L758-L773)
  keeps raw directory-entry accounting local because the remote namespace
  scanner cannot enforce that budget. The test sets the entry budget to
  1,000,000. A local coordinator may still traverse a remote drive.
* [The persistence code](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/cache.rs#L108-L161)
  distinguishes ordinary failures from a failed precondition or an
  unconfirmed primary revision. Only these last two dispositions can
  enter the local retry path.

## Evidence required for a pass

The test brackets acknowledged writes with per-node log observations
inside one drive slowdown. It compares append-only sequences of structured
events at the beginning and end of contention and again after recovery.

1. On one node, a periodic save failure for the fixture bucket must be
   followed by a local `checkpoint_retry_requeued` for the same cause
   during the slowdown. Match every eligible failure and every local
   requeue in both directions. The retry budget permits attempts 1–3.
2. After each requeue, require a new [plan for the fixture bucket](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/io_cache.rs#L1374-L1388)
   with the recorded cycle. Additional retries must keep the pool, set,
   cycle and plan epoch consistent and advance the attempt number.
3. Require one [bucket completion](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/io_cache.rs#L2465-L2474)
   before the next [set completion](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/io_cache.rs#L2878-L2892).
   The latter must match the retry's pool, set and cycle, report full
   coverage and count every bucket as completed. Carried values alone
   cannot satisfy the count.
4. Check a newer published certificate, LIST membership, object and byte
   totals, and zero pending dirty buckets at every endpoint.

The bucket completion line omits the cycle and the attempt ID. The
`:completed-retry?` diagnostic indicates this ordered chain of observations.
It cannot independently identify the exact attempt that wrote the line.
A later completion without the matching plan and set receipt leaves the
result `unknown`. So do missing pairs, a missing conflict or a broken
log sequence, even if another endpoint has a complete chain.

Any observed hard scan failure or exhausted retry budget for the fixture
bucket after opening the window fails the run, even if a subsequent log
is missing. The narrower `:failed-retry?` flag identifies a hard failure
immediately following an eligible save error with the same cause. Exhaustion
is reported as a hard failure separately from the original lost requeue.
Per-node `scan_checkpoints_persisted` and `scan_checkpoint_save_failures`
remain diagnostic. Neither a successful periodic save nor a remote retry
certifies local recovery.

## Related RustFS tests

On an unmodified RustFS source checkout, run the checkpoint unit tests
with `cargo test -p rustfs-scanner --lib checkpoint_ -- --test-threads=1`.
The [persistence tests](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/tests.rs#L859-L892)
exercise a stale cache revision. The [local worker tests](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/tests/local_drive_recovery.rs#L246-L378)
force a retry or exhaust the budget. Their test-only hook returns before
the save-failure log is emitted. These tests complement the distributed
run and cannot supply its missing evidence.
