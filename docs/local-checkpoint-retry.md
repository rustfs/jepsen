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

The test brackets acknowledged writes with per-node log observations
inside one drive slowdown. It reads structured JSON for the exact bucket.
It requires an eligible periodic save failure, the corresponding local
`checkpoint_retry_requeued` event within the retry budget, a subsequent
completed bucket scan and no hard failure. A matching hard failure after
the eligible save error reproduces the original defect. The final pass
checks a newer published certificate, LIST membership, object and byte
totals, and dirty-bucket counts at every endpoint.

A successful periodic save or a remote requeue alone leaves the issue
unverified. The result stays `unknown` when the conflict is missing.
Per-node `scan_checkpoints_persisted` and `scan_checkpoint_save_failures`
are retained as diagnostics. These metrics alone cannot certify a retry.

The complementary RustFS tests in
[`local_drive_recovery.rs`](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/scanner/src/scanner_io/tests/local_drive_recovery.rs#L246-L364)
force one retry or exhaust the retry budget through a Rust unit-test-only
hook. Their result is separate from the distributed run.
