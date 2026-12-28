# Single-reader ListObjectsV2 pressure

Use disposable Jepsen nodes only. Normal cluster setup clears RustFS data.
The short control uses 2,000 one-byte objects by default.

```sh
lein run test -w list-pressure --topology 4x1 --concurrency 4 \
  --faults kill --nemesis-interval 3 --time-limit 30 --rate 1
```

[The original incident](https://github.com/rustfs/rustfs/issues/9395) involved
622,669 small objects on a single drive, with 5,139 keys under the sampled
prefix. To approximate that object count and total payload, allow at least
38.66 GiB for data plus filesystem and RustFS overhead.

```sh
lein run test -w list-pressure --topology 1x1 --concurrency 1 --faults none \
  --list-object-count 622669 --list-object-bytes 66657 --time-limit 30 --rate 1
```

The fixture uses equal-size synthetic objects. It does not recreate the
original image-size distribution. Seeding runs before the timed phase and
can take much longer than the configured time limit. The checker reports
`:issue-object-count?` separately from a smaller run's verdict.

One client at a time lists a prefix with `max-keys=10`. Its request deadline
is at least 45 seconds so the reported 31-second 503 can reach the client.
Before faults and after recovery, every configured node also serves a HEAD,
a GET with SHA-256 verification and a complete paginated listing of the
fixture. Every page must match the expected ordered keys. The reader retains
one page and the set of seen continuation tokens.

A 503 during a healthy run or a required baseline or final read fails the run.
Fault-window request failures are counted separately. A missing seed, missed
node or absent readiness barrier leaves the result inconclusive. Use at
least as many workers as nodes for complete coverage.
