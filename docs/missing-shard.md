# Missing-shard controls

Run only against disposable Jepsen nodes. Standard database setup clears
RustFS data. These explicit workloads require a single pool, no external
faults, and at least one worker per node for complete coverage.

```sh
lein run test -w ec0-fail-closed --topology 1x1 --concurrency 1 --faults none
lein run test -w ec1-heal --topology 3x2 --concurrency 3 --faults none
```

The EC:1 case also accepts a reduced 3x1 fixture. The workload sets
`RUSTFS_STORAGE_CLASS_STANDARD` and verifies actual parity and drive counts
via the storage summary before moving any file.

Each run creates a new UUID-named bucket, a 2 MiB non-inline object, and a
control marker. It verifies both objects from every node first. On a single
drive, the trial moves only the fixture object's unique `part.1` into
`/run/rustfs-jepsen/<fixture-bucket>.part.1.bak`. The target is the second
node's second drive for 3x2, its first drive for 3x1, and the sole drive for
1x1. The source must disappear and its backup must match the original SHA-256.

* [EC:0](https://github.com/rustfs/rustfs/issues/9764) requires explicit
  failed full and range GETs while the control object is readable. Transport
  timeouts cannot prove correct rejection. A successful read fails the test.
* [EC:1](https://github.com/rustfs/rustfs/issues/8953) requires byte-exact
  full and range reconstruction. The test requests a deep heal on this bucket
  and verifies the original file's checksum before rollback. It records if
  repair already occurred before the admin call. This is a single-shard
  control for the reported multi-directory loss.

The trial restores a missing original file in a finally block. It never
overwrites a repaired file. A mismatched existing file preserves the backup
and fails the run. If interrupted, inspect the recorded victim and backup
before restarting the fixture. The backup is temporary and will not survive
a reboot. Final full, range and marker reads must succeed on every node.
