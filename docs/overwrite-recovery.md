# Overwrite recovery on four nodes

**Use four disposable Linux nodes in an isolated lab.** Setup and teardown
delete the contents of `/var/lib/rustfs/data1` on every host for every run.
The probes also change drive permissions, stage object metadata and restart
RustFS. Run a single matrix per checkout and cluster so that Jepsen’s
`latest` link always points at the current run.

Use one pool with one four-drive erasure set (`4x1`, EC:2). The probes stage
one object across every drive. Multiple pools or erasure sets require locating
the object's own set and are outside this test.

From the repository root on the control host, use four numbered hostnames
that resolve on all nodes and a login with passwordless sudo.

```bash
scripts/run-overwrite-recovery-matrix.sh \
  --nodes n1,n2,n3,n4 --username jepsen \
  --ssh-private-key /path/to/key --local-binary /path/to/linux/rustfs
```

The script forwards Jepsen options such as `--skip-os-setup` for preconfigured
hosts and `--candidate-sha256` to check the installed binary. Each run uses
four workers. The defaults are `JEPSEN_TIME_LIMIT=30`
seconds of timed load, `JEPSEN_NEMESIS_INTERVAL=3` seconds between fault
operations on average and `JEPSEN_RATE=1` operation per second.
The S3 request timeout is `JEPSEN_REQUEST_TIMEOUT_MS=15000` to allow
the first post-recovery write to complete on a busy cluster. The serial
warmup, recovery, isolated EC:2 probe, restart and final reads add time.

| Run | Required nemesis evidence |
| --- | --- |
| `none` | No external fault operations |
| `kill` | `:kill` reports killed nodes, then `:start` reports all four started |
| `pause` | `:pause` reports paused nodes, then `:resume` reports all four resumed |
| `partition` | `:start-partition` reports isolated peers, then `:stop-partition` reports network healed |
| `drive` | `:fail-drive` reports a node and directory, then `:restore-drive` includes that pair |

Each fault run must start an overwrite PUT during a confirmed fault and
report all nodes ready after recovery. For kill, pause and drive at least one
of those overwrites must be acknowledged. A partition may remove write
quorum, so the gate reports the number acknowledged and allows zero in
that interval. In every run at least one overwrite must be acknowledged
during the timed load. The gate checks nemesis replies in the
history. It does not independently measure kernel or network state.
Every run must confirm two seeded versions, an EC:2 write rejection with
two drives offline, recovery of both drives and a successful restart followed
by tag and object checks on the same four distinct endpoints. A nonzero CLI exit, missing
evidence, `:unknown` or `false` fails the matrix.

The script prints a fresh `store/overwrite-matrix-*` directory. Each run
keeps the CLI log, exit code, checker result, EDN history and gate log.
To recheck a saved run without touching the cluster, pass its directory
and fault name. The gate replays the workload checker and compares the result
with the original before accepting the run.

```bash
java -Djava.awt.headless=true -cp "$(lein classpath)" clojure.main scripts/check-overwrite-recovery.clj \
  store/overwrite-matrix-REPLACE/kill kill
```

## One missing verifier

Use the negative control twice on the same kind of disposable lab, with
the matrix stopped. Run the command once for each phase name,
`versioned-tag-restart-verify` and `overwrite-final-verify`.

```bash
java -Djava.awt.headless=true -cp "$(lein classpath)" clojure.main \
  scripts/overwrite-final-outage.clj versioned-tag-restart-verify \
  --nodes n1,n2,n3,n4 --username jepsen --ssh-private-key /path/to/key \
  --local-binary /path/to/linux/rustfs --skip-os-setup
```

The wrapper stops the last RustFS process immediately before its selected
verification and restarts it in a `finally` block. A successful negative
control has CLI exit 2 and `:valid? :unknown`, three distinct readers for
the selected phase, four for the other, exactly the last endpoint in
`:missing-tag-endpoints` or `:missing-final-endpoints` and no workload
errors. A contradictory digest, missing object or wrong tag count still
fails the workload even if another reader could not respond.

## Reading the evidence

The warmup runs each required probe serially before the timed load.
Ordinary load overwrites use unique keys. For each acknowledged second PUT,
all endpoints must return its digest after restart. A lost response is
indeterminate. The checker compares every observation with its write, so
even unanimous stale data fails. It also checks two distinct seeded version
IDs, tag counts on GET and HEAD, tag values and successful per-drive residue
scans. Older histories without the required evidence can return `:unknown`.

The clock-skew fixture takes three real metadata snapshots in timestamp
order. On four drives it installs one backwards-clock live generation
with a V2 backup, two live V2 copies with V1 backups and one stale V1.
No abort receipts are present. Stale V1 cannot form a read quorum. On six
drives the three groups have two drives each. This adapts the
[upstream overwrite rollback test](https://github.com/rustfs/rustfs/blob/6fcef9a75995e4e97ac5c65b07c06ab853b0b8af/crates/e2e_test/src/distributed/overwrite_rollback_test.rs)
to a running cluster. A local file timestamp alone would leave the embedded
metadata unchanged.

The split tests measure visible service replies and final data. A rejection
does not establish that an operation was never committed internally.
The concurrent heal and PUT probe observes the resulting data and tags.
Its history cannot establish the precise internal scheduling of rollback.
