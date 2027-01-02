# RustFS Jepsen — Distributed Consistency & Fault-Tolerance Suite

For rustfs/rustfs#11068, pass `--mrf-same-set` when running `scanner-mrf-discharge` on a disposable single-pool 4x4 cluster with MRF and the scanner enabled. This fault fixture moves three of four inline metadata files per node for each of 16 fresh keys, stops one peer for 16 additional PUTs, and restarts it in a finally block. A dedicated reader continuously probes residue during the outage, rejoin and final drain. Verification requires cluster discharge, all 16 repaired metadata files, and unchanged payloads. Only use this option on a throwaway test cluster.

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**RustFS Jepsen** is the official [Jepsen](https://jepsen.io/) distributed verification suite for [RustFS](https://github.com/rustfs/rustfs). It deploys real multi-node RustFS erasure-coded clusters over SSH, drives concurrent S3 client traffic via the official AWS SDK v2, injects adversarial network, process, packet, drive, and clock faults, and verifies histories with **Knossos** and **Elle**.

## Workloads & Verified Properties

| Workload | Consistency Engine | Operations | Verified Properties |
|---|---|---|---|
| `register` | **Knossos** | `PutObject`, `GetObject`, `DeleteObject`, conditional `If-Match` / `If-None-Match` CAS | Per-object linearizability, strict HTTP 200 payload corruption detection, conditional writes/conflicts, and cold-key reads during load and after recovery |
| `append` | **Elle** (`elle.list-append`) | Conditional S3 read-modify-write list append | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item) with anti-vacuous append coverage & strict payload parsing |
| `versioned` | Custom durability checker | Versioned `PutObject`, `GetObject(VersionId)`, delete marker, `DeleteObject(VersionId)`, `ListObjectVersions` | Unique non-empty `VersionId`, zero lost/resurrected versions, single `isLatest`, SHA-256 integrity, cross-node listing convergence, and stale `If-Match` returns `404 NoSuchKey` on every endpoint while preserving the original marker and version after recovery |
| `multipart` | Custom atomicity checker | `CreateMultipartUpload`, out-of-order `UploadPart` (≥5 MiB), `CompleteMultipartUpload`, explicit `AbortMultipartUpload`, concurrent `GetObject` | All-or-nothing visibility, real-time freshness, exact cross-node post-heal SHA-256, and a setup probe for declared part checksum rejection and retry |
| `list` | Custom convergence checker | Concurrent `PutObject` (overwrites & nested prefixes), `DeleteObject`, mid-run & cross-node post-heal `ListObjectsV2` | Every committed live key present, zero resurrected/phantom/duplicate keys, full cross-node listing convergence |

The register workload conditionally creates and replaces a separate key before the client load starts. It samples that key during the run and checks the first final GET from each node against the acknowledged replacement's value and SHA-256. With faults enabled, it requires the runner's successful readiness barrier before accepting final reads and reports sample errors during the fault phase separately. A stale value, changed payload, or failed first final read fails the check. Missing evidence produces an inconclusive result.

For [RustFS #10166](https://github.com/rustfs/rustfs/issues/10166), add `--verify-http1-etag` to a `--workload multipart` run with a candidate binary and at least two nodes. After recovery, each coordinator receives a signed HTTP/1.0 `UploadPart`. The probe requires one literal `ETag` response header, uses its value to complete through a peer, and checks the recovered object's SHA-256. The default multipart workload does not require exact header spelling.

The `versioned` workload also seeds two plain versions before faults and repeats an unaligned 4 MiB range read of each version on every recovered endpoint. It checks HTTP 206, the exact `Content-Range` and `Content-Length`, version IDs, and body digests. For a single-disk run, use `--topology 1x1 --rustfs-env RUSTFS_VOLUMES=/var/lib/rustfs/data1`. See [RustFS #10059](https://github.com/rustfs/rustfs/issues/10059) for the separate Linux allocator performance workload.

Three additional workloads exercise versioned SSE-KMS reads, encrypted ILM transition retries and OIDC key rotation. Select them individually with `--workload` or together with `--suite identity-encryption`. See [encrypted version and tier histories](docs/encrypted-history.md) and [OIDC rotation](docs/oidc-rotation.md).

Plus 7 dedicated distributed storage-engine chaos workloads (`--suite storage`):
- `crash-recovery`: Mixed inline + non-inline EC-striped durability under simultaneous full-cluster `SIGKILL` (`--faults crash-all`). Two warmup objects must survive a confirmed kill and restart of all nodes, then be readable on every endpoint.
- `bitrot-heal`: Non-inline `part.*` bit-flip / 1-byte tail truncation / `xl.meta` corruption + cross-stripe `Range` GET parity reconstruction + verified physical on-disk deep heal (`scanMode=2`)
- `batch-delete`: S3 `DeleteObjects` batch atomicity and mixed WORM-locked batch protection
- `dlock-cache-coherence`: `HeadObject`/`GetObject`/`Range` triple coherence, cross-node overwrite cache coherence, and post-heal lock checks using the V5 `topLocks` view
- `bucket-lifecycle`: Concurrent `CreateBucket`/`DeleteBucket`, `BucketNotEmpty` protection, deleted-bucket non-resurrection (`#9647`), and clean recreate
- `hdd-slow-disk`: Single-drive HDD gray-failure (`--faults slow-disk`, require successful reads and writes inside a confirmed fault window and verification through every restored endpoint) tail-latency, zero-loss durability, and Scanner `disk_io_budget` backpressure & concurrency recovery
- [`unversioned-overwrite-recovery`](docs/overwrite-recovery.md) checks overwrite rollback, acknowledged writes, version tags and residue on every endpoint after restart. The four-node matrix includes process, partition and drive faults.

For [RustFS #10197](https://github.com/rustfs/rustfs/issues/10197), run `crash-recovery` with `--faults crash-all --rustfs-env RUSTFS_DURABILITY_MODE=strict --rustfs-env RUSTFS_DELETE_LOG_ENABLE=true`. This records two unversioned deletes and a same-key replacement, then sends one DeleteObjects request for the newest explicit version of each of two keys in a separate versioned bucket. After restart, every endpoint must omit the deleted unversioned key and return the replacement's exact payload. On the versioned bucket, each deleted VersionId must remain absent, each older version must be readable by VersionId and as the current version with its original bytes, and ListObjectVersions must report exactly the older versions as current with no delete markers. The result's `:crash-recovery-evidence` covers the acknowledged mutations, process crash, restart and endpoint reads. Verify delete-log activation separately with evidence from the candidate. A power-loss run also needs a block-device fault that discards unsynced writes.

Plus Gate 3 Reliability Certification workloads (`--suite cert`, tracking `rustfs/backlog#3491`):
- `conditional-cas`: Data-Lake / Apache Iceberg atomic commit linearizability over S3 (`If-None-Match: *` genesis race + monotonic `If-Match: "<etag>"` CAS chain, zero dual winners/lost updates, byte-exact snapshot SHA-256 across all surviving endpoints, and anti-vacuous transition guard)
- `repl-delete-marker-chaos`: Replication DeleteMarker read-proxy safety (`#3478`) & status write-back lock-wedge guard (`#3485`) — proves unversioned read-proxy GET never bypasses an acknowledged source DeleteMarker to serve a stale target version and prevents sustained HTTP 503 read wedges
- `rolling-upgrade-cas`: Mixed-version 1-by-1 rolling upgrade (`--upgrade-from-binary` -> `--local-binary`) under continuous conditional CAS and versioned traffic — proves zero CAS regressions, zero mixed-version HTTP 500 `InternalError` spikes, full cluster target-version convergence, and post-upgrade scanner/usage health without deadlocked `Unknown` state (`#3489`)

Run `--workload bucket-resync-scan-failure --topology dual-3x2 --pools 1 --faults none` for [RustFS #10283](https://github.com/rustfs/rustfs/issues/10283). The workload revokes source bucket enumeration during resync, checks that the incomplete-scan error survives a peer read and an origin restart, and verifies the replica digest after a new resync.

### Scanner observations across a leader restart

For [rustfs/rustfs#10810](https://github.com/rustfs/rustfs/issues/10810), use a disposable single-site Jepsen cluster that keeps quorum with one node down. Inside the provisioned control container, run

```sh
lein run test --workload scanner-hot-observation --topology 4x4 --pools 1 \
  --faults kill --concurrency 4 --key-count 2048 --rate 8 --time-limit 600 \
  --request-timeout-ms 15000 --username jepsen --ssh-private-key /root/.ssh/id_ed25519
```

The workload owns the kill schedule. It discovers the scanner lock holder, stops that node, verifies a different holder, restarts the original node and waits for cluster readiness. Writers use a random fresh bucket, issue the first `--key-count` PUTs without pacing, then keep appending unique 1 KiB objects at `--rate` through all three windows. Each window gets one third of `--time-limit`. Quiescent verification has an additional `--time-limit` seconds. Use the existing `--local-binary` option to run on a candidate build.

The checker requires acknowledged writes and a stable completed observation before, during and after the outage. The last observation may remain visible during failover. After rejoin it must advance while the writer is still active. A poll brackets AccountInfo with two DataUsageInfo reads on the same node. A changing publication or sidecar is discarded. A partial progress sample smaller than the last completed observation must occur. Early certification, missing phase evidence and failure to hit this reset all fail the run. Increase the window or burst size if the fixture misses the overlap.

The proposed `accountinfo?view=snapshot` bucket field `observed_usage` carries `objects`, `size` and `completed_at` in Unix milliseconds, matching [auto-testing #366](https://github.com/rustfs/auto-testing/pull/366). RustFS 1.1.0 lacks this estimate, so an exercised run should report `:account-mismatch`. Estimates must stay out of measured rows and namespace totals. After writers drain, the checker reconciles every acknowledged key with paginated LIST and requires a later certificate matching both APIs and the listed object and byte counts. The test covers Admin responses and namespace accounting. Browser rendering, quota admission and adding a pool are separate checks.

Run `lein test rustfs.jepsen.scanner-hot-observation-test` without a cluster for the generator, wire decoding and mutation tests. They replay an accepted history, inject individual regressions while keeping the final result healthy, and separately invalidate the final certificate and inventory.

## Nemesis Fault Matrix

Powered by `jepsen.nemesis.combined` plus 8 RustFS storage & network chaos nemeses (13 total):

- `partition`: Random halves, majorities ring, and isolated single node via `iptables`.
- `asymmetric-partition`: One-way TCP drops and non-transitive bridge partitions (`A <-> B <-> C`, `A -X- C`) on the S3/RPC port.
- `kill`: `SIGKILL` and restart of `rustfs` processes via `start-stop-daemon` (configurable `--kill-targets`).
- `crash-all`: Simultaneous full-cluster `SIGKILL` power-loss simulation + restart of all active nodes.
- `pause`: `SIGSTOP` / `SIGCONT` process stalls simulating long GC / kernel I/O freezes.
- `packet`: `tc netem` latency jitter (100ms ± 40ms), 15% loss, 20% reorder (with 50ms delay), 5% duplicate, and 2% corruption.
- `drive`: Deny new path access to one drive (`chmod 0000`) for the unprivileged RustFS process, then restore permissions.
- `drive-ro`: Read-only drive (`chmod 0555`) inducing quorum write-asymmetry while the drive still serves stale reads.
- `slow-disk`: Degraded HDD gray-failure throttling on a single drive via Linux `cgroup v2 io.max` (`--slow-disk-mbps`, `--slow-disk-iops`) or drive-local direct-IO saturation fallback.
- `bitrot`: Bounded on-disk `part.*` bit-flip, 1-byte tail truncation (`#8005`), and `xl.meta` corruption (`#5837`) + a V5 deep heal job scoped to the bucket on the management listener.
- `disk-full`: Bounded `ENOSPC` balloon exhaustion on one drive (`--enospc-max-mb`) + cleanup, testing degraded writes and `ENOSPC` `DeleteObject` (`#9461`).
- `clock`: Wall-clock skew bumps (enabled on independent Linux VMs / bare-metal nodes; omitted in shared-kernel Docker).
- `clock-jump`: Large forward wall-clock jump (`--clock-jump-days`, default +45d, independent VMs only) targeting WORM COMPLIANCE retention and ILM expiration.

## Official Topologies

| Topology | Nodes × Drives | Total Drives | Erasure Sets | Parity | Read Quorum (`R`) | Write Quorum (`W`) | `RUSTFS_VOLUMES` Expansion |
|---|---:|---:|---:|---:|---:|---:|---|
| `4x8` | 4 × 8 | 32 | 2 × 16 | 4 | 12 | 12 | `http://n{1...4}:9000/var/lib/rustfs/data{1...8}` |
| `4x4` | 4 × 4 | 16 | 1 × 16 | 4 | 12 | 12 | `http://n{1...4}:9000/var/lib/rustfs/data{1...4}` |
| `3x2` | 3 × 2 | 6 | 1 × 6 | 3 | 3 | 4 | `http://n{1...3}:9000/var/lib/rustfs/data{1...2}` |
| `4x2` | 4 × 2 | 8 | 1 × 8 | 4 | 4 | 5 | `http://n{1...4}:9000/var/lib/rustfs/data{1...2}` |

The DB harness always exports a shared `RUSTFS_RPC_SECRET` (`--rpc-secret`, default `jepsen-rpc-secret`). RustFS will not derive internode RPC authentication when either root credential is still the public default `rustfsadmin`, which is what this suite uses. It sets `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true` only when every data directory on a node has the same `st_dev` (the Docker one-volume-per-node layout). Separate disks keep RustFS's physical-disk independence check on.

## Quickstart

### 1. Run Checker & Topology Unit Tests (No Cluster Required)

Requires JDK 21 or newer and [Leiningen](https://leiningen.org/).

```bash
lein test
lein run test --help
```

### 2. Run Against a Docker Cluster (`4x4` or `3x2`)

```bash
export JEPSEN_SSH_PUBKEY="$(cat ~/.ssh/id_ed25519.pub)"
export JEPSEN_SSH_KEY="$HOME/.ssh/id_ed25519"

# Start 4x4 topology (4 RustFS nodes + control container)
./scripts/up.sh 4x4

# Execute a single workload inside the control container
docker exec -it rustfs-jepsen-control \
  lein run test \
    --topology 4x4 \
    --workload register \
    --time-limit 90 \
    --concurrency 8 \
    --rate 10 \
    --faults partition,kill,pause,packet,drive \
    --username jepsen \
    --ssh-private-key /root/.ssh/id_ed25519

# Or run all 5 workloads sequentially
docker exec -it rustfs-jepsen-control ./scripts/run-suite.sh 4x4

# Tear down and switch to 3x2 (volumes are wiped so format.json is never reused)
./scripts/up.sh 3x2
```

For [RustFS #10282](https://github.com/rustfs/rustfs/issues/10282), run `--topology 4x1 --pools 1 --workload replacement-timeout --faults none` on four isolated Linux nodes where the harness can mount tmpfs under `/var/lib/rustfs`. The fixture writes two non-inline keys to EC:2 storage, replaces one drive with a fresh mount, and leaves the generic heal timeout at zero. It requires a definitive, verified completion for that slot, byte-identical replacement shards, and matching S3 reads through all four endpoints. Its degraded read runs with the replacement node stopped.

To exercise the [remounted timeout](https://github.com/rustfs/rustfs/issues/10282#issuecomment-7866893086), add `--upgrade-from-binary <legacy> --local-binary <candidate>`. Start all four nodes on a legacy build before rustfs/rustfs#10290 with replacement status v2 (for example `63cb1a9920`). This run adds 2,048 bulk keys, disables parallel page repair and sets a one-second deadline. It requires an exhausted `Heal task timeout` and a survivor's durable disk-walk cursor past the non-inline `bulk/0` key. If the old build fails to reproduce both conditions, the run fails.

With all four nodes stopped, the fixture moves the target's `bulk/0` out of the bucket, verifies its absence, then changes only the mount ID using a private staging mount. It installs the candidate on all nodes before starting any of them. The checker compares running executable hashes across both fleets and requires a verified successor for the original slot. The target must clear `healing.bin` and restore the original shard hashes for all three probe keys, including `bulk/0`. Each endpoint must return the expected S3 bytes.

For [RustFS #10671](https://github.com/rustfs/rustfs/issues/10671), run `--topology 3x1 --pools 1 --workload replacement-delete-remnant --faults none` on three isolated Linux nodes with the same tmpfs permissions. The test stops node 3, deletes an empty bucket through node 2, rejoins node 3 and checks for a single empty directory on that node before replacing node 1. A missing remnant fails the fixture check, so an unexercised recovery path cannot pass. The test requires verified completion for node 1 within the 120-second polling window, matching live object shards and reads, and absence of the deleted bucket from HEAD and LIST on all three endpoints.

For rustfs/rustfs#9933, use `--topology 4x4 --pools 1 --workload degraded-put-register --faults kill --request-timeout-ms 15000` with at least four clients. The workload stops a known node, drives ordinary concurrent writes to one unversioned key, and waits for a complete MRF observation with zero active responsibilities after the node returns. It reads all four endpoints, stops a different coordinator, and repeats the reads with the returning node required for quorum. Knossos checks the history. The outage checker requires successful writes through two surviving endpoints and flags failed or indeterminate writes from surviving coordinators. For rustfs/rustfs#10164, the same run also requires every surviving coordinator to read an intact canary while the first victim remains offline. This checks S3 availability at read quorum during degraded writes; the RustFS native tests separately exercise heal dispatch and MRF cooldown. The second cut must be witnessed in the history, and only reads that finish before the cut node restarts count toward recovered quorum. This case uses an actual node outage and does not inject MRF receipt delays.

For rustfs/rustfs#10266 and #10267, run `--topology 4x4 --pools 1 --workload delete-marker-recovery --faults stale-disk-rejoin`. The workload repeats a suspended-bucket null delete while a node is isolated and once more after it rejoins. The checker requires a complete empty MRF checkpoint observation before the fault, a positive active count and tracked bytes during isolation, and a complete empty MRF observation after recovery. It also verifies the sole current null marker and the older version bytes through every S3 endpoint. Use a fresh test cluster so the MRF observations reflect this workload's writes.

#### Scanner usage during continuous writes

For [RustFS #10810](https://github.com/rustfs/rustfs/issues/10810), use a fresh unversioned bucket on a disposable cluster. This example assumes an AccountInfo schema that omits `bucket_incarnation`.

```bash
lein run test \
  --topology 4x4 --workload scanner-usage-convergence --bucket usage-hot \
  --local-binary /path/to/linux-rustfs --scanner-append-only \
  --faults kill --concurrency 8 --rate 40 --time-limit 120 \
  --scanner-usage-wait-sec 90 --allow-unincarnated-account-info
```

Run a baseline with `--faults none` and a full restart with `--faults crash-all`. The generator issues writes and polls before the first fault, continues through the timed workload, then polls after recovery before final verification. `--scanner-usage-wait-sec` sets separate time budgets for warmup, recovery sampling and waiting for a later scanner certificate. Each defaults to 30 seconds. Allow enough time for a full sweep.

- `--scanner-append-only` uses distinct PUTs and skips deletes, lifecycle rules and the quota fixture. The default workload retains mixed writes, deletes, ILM and quota checks.
- RustFS 1.1.0 exposes only scan progress on AccountInfo. Use `--scanner-account-progress-only` to replay that schema. The checker does not equate progress with a completed estimate. Missing cross-API evidence is `:unknown`, and a certified row regressing to initial scan still fails.
- The append-only mode requires a matching completed estimate in DataUsageInfo and AccountInfo between acknowledged PUTs. A changing publication does not count toward `:poll-counts :live-observed`. A certified-only run returns `:unknown` when it misses the hot-bucket path. Increase the workload or rate to keep the first scan busy.
- With `--scanner-append-only` and either `--faults kill` or `--faults crash-all`, the checker requires a successful stop and subsequent restart of the affected nodes. A full crash must cover every configured node. The recovery poll must start after the cluster reports all nodes ready. Missing evidence yields `:unknown`. Mixed fault schedules do not guarantee that each requested fault runs.
- While a bucket has only an estimate, `initial_scan` can remain true, `scan_progress` can restart and `/info` can report snapshot unavailability. Once observed, a bucket must retain an estimate or a measurement. The checker compares non-overlapping polls and requires complete samples on both sides of a restart.
- After writes stop, each Site A coordinator must independently return a complete final observation. Missing, failed or duplicated coordinator observations leave the run inconclusive. The checker compares object counts and bytes against paginated LIST, checks that the append-only inventory retains acknowledged keys and verifies the cluster totals in `/info`. Strict mode requires matching bucket incarnations on both DataUsageInfo and AccountInfo. `--allow-unincarnated-account-info` permits a missing AccountInfo incarnation and records `:account-info-unincarnated-compat`. It still checks the DataUsageInfo incarnation, certificate timestamp and any populated incarnation mismatch.

### 3. Testing a Locally Built RustFS Binary

```bash
lein run test \
  --topology 4x4 \
  --workload append \
  --local-binary /path/to/linux-rustfs \
  --time-limit 120 \
  --faults partition,kill,pause,drive
```

### 4. Inspecting Results & Gate 3 Certification Verdict Export

Jepsen stores every run under `store/rustfs-<topology>-<workload>/latest/`:
- `results.edn` — overall `:valid?` and the results of each checker. Read the workload, statistics and nemesis results before attributing an aggregate outcome to RustFS.
- `timeline.html` — interactive operation concurrency timeline
- `latency-raw.png` / `rate.png` — latency & throughput plots annotated with nemesis windows
- `n*/rustfs.log` — collected RustFS server logs from every cluster node

Export a fail-closed Gate 3 certification verdict (`schema_version: 1`, consumed by `rustfs/auto-testing/scripts/release_gate/cert_gate.py`):

```bash
lein run cert-verdict \
  --input store/ \
  --expected-workloads register,append,conditional-cas,repl-delete-marker-chaos,rolling-upgrade-cas \
  --version 1.0.8 \
  --source-sha <git-sha> \
  --package-sha256 <binary-sha256> \
  --output jepsen-cert-verdict.json \
  --strict-exit
```

### 5. Ephemeral Independent-VM Spot Fleet Runbook (`scripts/run-spot-jepsen.sh`)

To execute Gate 3 Jepsen certification with independent-VM `clock` and `clock-jump` nemeses on an ephemeral `rustfs-spot` fleet (with unconditional `trap ... EXIT` cluster teardown):

```bash
./scripts/run-spot-jepsen.sh \
  --inventory /path/to/spot-inventory.json \
  --topology 4x4 \
  --suite cert \
  --faults partition,asymmetric-partition,kill,pause,packet,drive,clock,clock-jump \
  --local-binary /path/to/linux-rustfs-new \
  --upgrade-from-binary /path/to/linux-rustfs-old \
  --candidate-version 1.0.8 \
  --source-sha <git-sha> \
  --package-sha256 <binary-sha256> \
  --output-dir ./spot-jepsen-evidence \
  --teardown-cmd "rustfs-spot destroy --run-id <run-id>"
```

Use `--dry-run` to validate the Spot inventory JSON / plain-text nodes file and inspect the exact SSH preflight, `lein run test`, `lein run cert-verdict`, and teardown plan without contacting remote hosts.

### Expansion release gate

Run the [Jepsen Expansion Release Gate](.github/workflows/expansion-gate.yml) with the candidate URL and SHA-256. The workflow accepts a Linux executable or Debian package and records the executable digest in the evidence. The hosted harness provisions isolated SSH nodes and separate device mounts.

The matrix enforces the RustFS pool expansion product contract — strict uniform erasure stripe width `W` and effective EC parity `M` across all pools:
- **Positive same-width appends**: `1x1 + 1x1`, `1x2`, `1x4`, `2x2`, `3x2`, `4x2`, `4x4`, `4x8`, plus multi-set variable-shape same-width layouts (`1x4 + 2x2` [W=4 EC:2], `4x4 [1×16] + 4x8 [2×16]` [W=16 EC:4]). Pass `--large` (or `JEPSEN_EXPANSION_LARGE=1`) on an 8-node fleet to run the `4x2`, `4x4`, `4x8`, and `multiset-4x4-4x8` lanes.
- **File-staged (`append`) and direct API (`direct-append`) hot expansion**: covers both pre-staged startup files and direct `volumesSpec` submission while existing nodes retain their old `jepsen-expansion.env` on disk, verifying every node's persisted `jepsen-expansion.env` matches the new topology before any restart.
- **Negative policy & config-drift rejections** (both hot and cold): rejects mixed stripe widths (`mixed-width`: `2x4` W=8 EC:2 + `1x4` W=4 EC:2; `snsd-mixed-width`: `1x1` W=1 + `1x4` W=4), parity-capacity violations (`parity-capacity`), and per-node config drift where all nodes share identical `RUSTFS_VOLUMES` yet differ in `RUSTFS_STORAGE_CLASS_STANDARD` (`parity-drift`, `retained-ec-drift`) or `RUSTFS_ERASURE_SET_DRIVE_COUNT` (`stripe-width-drift`).
- **True `RUSTFS_CONFIG_FILE` restart, rolling + full restart, cross-node cutover canaries, faults, rebalance & decommission**: every node boots by sourcing only `RUSTFS_CONFIG_FILE` on the node itself (never merging parsed topology vars into child env), passes both node-by-node rolling restart and simultaneous full restart, spreads live cutover canaries across coordinator, non-coordinator retained peers, and joining nodes, injects expansion-window faults (`fault-peer-commit-drop`, `fault-config-write-ro`, `fault-retry-idempotency`), and verifies rebalance (`POST /rebalance/start`, `GET /rebalance/status`, 409 conflicts during maintenance/decommission) and decommission safety before retiring Pool 0. Per-lane histories and comparison results stay available when a case fails.

## Documentation

- [Workload Coverage Matrix and Fixture Requirements](docs/coverage-matrix.md)
- [Topologies & Quorum Math](docs/topologies.md)
- [Fault Model, VM Clock Skew & Result Analysis](docs/fault-model.md)
- [Deterministic Simulation Testing Companion (`rustfs/DST`)](https://github.com/rustfs/DST)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

### Retention admission regression

With an isolated four-node candidate cluster and `RUSTFS_OBJECT_RETENTION_MAX_IN_FLIGHT=1` on each node, provide the four S3 URLs in `JEPSEN_RETENTION_ENDPOINTS` (comma-separated) and test credentials in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Run `lein test rustfs.jepsen.retention-admission-test` from a host or control container that can reach those endpoints.

For the configuration-only DELETE regression, supply at least two distinct S3 node URLs from the same isolated candidate cluster in `JEPSEN_BUCKET_CONFIG_ENDPOINTS` and use test credentials in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Run `lein test rustfs.jepsen.bucket-configuration-delete-test`. It issues the two configuration clears concurrently on different nodes and verifies the resulting configuration and object bytes on every supplied node.

The first node receives all retention updates and the ordinary PUT. The other three read every affected version before retrying a rejected update. The test creates buckets and retained objects, so use a disposable cluster.

### Historical delete metadata regression

For [rustfs/rustfs#10308](https://github.com/rustfs/rustfs/issues/10308), use a disposable four-node EC 12+4 cluster with all drives online, a never-versioned bucket, and no bucket Object Lock. Set `JEPSEN_DELETE_METADATA_ENDPOINTS` to four distinct comma-separated S3 node URLs and `JEPSEN_DELETE_METADATA_BUCKET` to a dedicated bucket named `jepsen-delete-residue-<suffix>`. Set test credentials in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

Preload and verify these keys offline before each run. Use a single unprotected null generation except for the protected backups in the last row.

| Key | Disk fixture | Initial HEAD | Each DELETE |
| --- | --- | --- | --- |
| `split-live-marker` | 11 matching external objects, one newer canonical null marker for the current bucket incarnation with its residual shard, four missing | 503 | 204 |
| `inline-no-backups` | 10 matching inline objects, six missing | 404 | 204 |
| `inline-matching-backups` | Same inline split with matching per-drive rollback backups on two live and all six missing drives | 404 | 204 |
| `inline-legacy-backups` | Same backup layout with legal hold enabled in backup metadata | 404 | 503 ServiceUnavailable |

Run `lein test rustfs.jepsen.historical-delete-metadata-test`. For each key, the test checks all peers before the first DELETE, rotates writes through the four peers twice and checks HEAD 404 and GET 404 NoSuchKey on every peer after each attempt. The test checks client-visible outcomes only. It cannot distinguish an absent inline fixture from a sub-quorum object by HEAD or verify physical cleanup. Without the endpoints, only checker assertions run.

### Committed delete with a stale shard backup

For [rustfs/rustfs#11012](https://github.com/rustfs/rustfs/issues/11012), use a stopped disposable four-node EC 4+4 cluster with a never-versioned, unlocked bucket named `jepsen-delete-residue-<suffix>`. Restore a test fixture of the external multipart key `committed-delete-backup` with no current `xl.meta`, seven finished receipts and one unfinished receipt for transaction T. The last drive must retain the journal's data directory with parts, a stale `xl.meta.bkp` and `recovery-delete-data.T`. Use a real snapshot with valid metadata. The test checks fixture identity and layout but does not decode backup metadata or create the live fixture.

Set `JEPSEN_COMMITTED_DELETE_DRIVES` to eight comma-separated read-only drive mounts, `JEPSEN_COMMITTED_DELETE_TX` to T, `JEPSEN_COMMITTED_DELETE_BUCKET` to the bucket and `JEPSEN_COMMITTED_DELETE_ENDPOINTS` to four distinct comma-separated S3 node URLs. Supply test credentials via `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Run `lein test rustfs.jepsen.committed-delete-test` and start all four nodes when prompted. Within 180 polls at one-second intervals all drives must shed both the old shards and transaction files. Every peer must then return HEAD 404 and GET 404 NoSuchKey. The probe issues no DELETE. Without the drives variable only the local filesystem assertions run.
