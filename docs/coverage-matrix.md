# RustFS Jepsen workload coverage

The suite registers 59 workloads across core (5), storage (7), enterprise (19), scanner (9), composite (2), advanced/upgrade (14), and identity/encryption (3) checks (plus `--suite cert` for Gate 3 certification). The tables describe checker targets. Live coverage depends on the fixture and on evidence recorded during the run.

## S3 Tables and S3 Vectors (opt-in)

| Workload | Required observations |
|---|---|
| [`s3-tables-append`](iceberg-noop.md#competing-appends) | Overlapping Iceberg commits from one base during a peer outage produce one winner and one conflict. The retry preserves both appends and every peer returns the same snapshot chain and file hashes after restart. |
| [`s3-vectors`](s3-vectors.md) | An interrupted scan retains its old snapshot across peers. Fresh reads reflect both concurrent mutations and the filtered query returns only the updated row during the outage and after restart. |

## Identity and encryption histories (`--suite identity-encryption`)

| Workload | Required observations |
|---|---|
| `encrypted-version-history` | Two acknowledged SSE-KMS versions, a load sample, and exact full/range/current reads on every configured node after recovery. |
| `sse-s3-without-kms-default` | A running KMS without a service default on every node, two acknowledged SSE-S3 versions, and exact encrypted full/range/current reads from every node after recovery. |
| `encrypted-tier-history` | The old version is observed on the named remote tier before overwrite, the transition is retried, and post-recovery historical reads still return those bytes. |
| `oidc-jwks-rotation` | Per-node issuance checks across JWKS rotation, discovery outage and recovery. |

See [encrypted history requirements](encrypted-history.md) and [OIDC rotation](oidc-rotation.md).

## Core Workloads (`--suite core`)

| Workload | Engine / Checker | Verified Invariants |
|---|---|---|
| `register` | Bounded Knossos per key | Linearizable PUT / GET / DELETE and conditional CAS, strict HTTP 200 payload corruption detection, explicit success and conflict samples |
| `append` | Elle `list-append` + `append-coverage-checker` | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item), non-vacuous append coverage, strict HTTP 200 payload parsing |
| `versioned` | `versioned-checker` | Non-empty unique `VersionId`, zero lost/resurrected versions, single `isLatest`, exact SHA-256 (including `:info` PUTs), hard version delete, cross-node `ListObjectVersions` convergence |
| `multipart` | `multipart-checker` | ≥5 MiB out-of-order multipart all-or-nothing visibility, empty `ListParts` (`0` parts, `#10678`) and single-part `ListParts` (`1` part) availability under single-node faults, explicit `AbortMultipartUpload` non-visibility, mid-run real-time freshness, cross-node post-heal SHA-256 |
| `list` | `list-consistency-checker` | Complete cross-node `ListObjectsV2` convergence over overwrites & nested prefixes, zero deleted resurrections, zero phantom or duplicate keys |

## Storage Engine Chaos Workloads (`--suite storage`)

| Workload | Checker | Verified Invariants |
|---|---|---|
| `crash-recovery` | `crash-recovery-checker` | 100% survival of acknowledged inline and non-inline EC-striped writes across simultaneous full-cluster `SIGKILL` (`:crash-all`), cross-node bit-exact SHA-256 |
| `bitrot-heal` | `bitrot-heal-checker` | Non-inline `part.*` bit-flip, 1-byte tail truncation (`#8005`), and `xl.meta` corruption (`#5837`), byte-`Range` parity reconstruction, verified physical on-disk deep heal using V5 `healJobs` with the bucket in the request body and `options.scanMode=2` |
| `batch-delete` | `batch-delete-checker` | S3 batch `DeleteObjects` atomicity, zero resurrection of reported-deleted keys, strict WORM COMPLIANCE+LegalHold protection inside mixed batches |
| `dlock-cache-coherence` | `dlock-cache-coherence-checker` | `HeadObject`/`GetObject`/`Range` ETag & length coherence, cross-node overwrite cache convergence, zero orphaned distributed locks in the V5 `topLocks` view |
| `bucket-lifecycle` | `bucket-lifecycle-checker` | `BucketNotEmpty` rejection, zero deleted-bucket resurrection (`#9647`), clean bucket recreate without stale object ghosting, cross-node `ListBuckets` convergence |
| `hdd-slow-disk` | `hdd-slow-disk-checker` | Single-drive HDD gray-failure (`:slow-disk`) zero-loss durability, read/write forward progress & latency percentiles, and Scanner `disk_io_budget` / concurrency recovery |

## Enterprise Workloads

The `enterprise` and `all` suites omit seven probes that lack feature evidence. Use `--workload NAME` to run an explicit probe.

| # | Workload | Checker | Key Distributed & Chaos Invariants |
|---:|---|---|---|
| 1 | `site-replication` | `site-replication-checker` | Active-active multi-site convergence across IAM/policies/buckets/objects; zero loops |
| 2 | `bucket-replication` | `bucket-replication-checker` | Cross-cluster version & delete-marker replication; out-of-order stale-gen rejection; `REPLICA` loop guard |
| 3 | `worm` | `worm-checker` | `COMPLIANCE` / `GOVERNANCE` / Legal Hold enforcement against bypass & clock-skew attacks |
| 4 | `lifecycle-transition` | `lifecycle-transition-checker` | Cold-tier transition never clobbers newer client overwrite or loses data on tier outage |
| 5 | `lifecycle-expiration` | `lifecycle-expiration-checker` | Accurate age expiration without premature deletion or WORM-locked expiry |
| 6 | `lifecycle-tag` | `lifecycle-tag-checker` | `Prefix + Tag` AND-rules & TOCTOU safety when objects are re-tagged mid-scan |
| 7 | `pool-expansion` | `pool-expansion-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 8 | `pool-decommission` | `pool-decommission-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 9 | `pool-rebalance` | `pool-rebalance-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 10 | `decommission-safety` | `decommission-safety-checker` | Concurrent overwrite & delete barriers, WORM retention preservation, crash durability |
| 11 | `rebalance-safety` | `rebalance-safety-checker` | Source-shard bitrot healing, destination-durable-before-source-delete, zero duplicate listings |
| 12 | `oidc` | `oidc-checker` | Fail-closed rejection of forged/expired/wrong-aud/revoked/retired-kid tokens; JWKS rotation & outage caching |
| 13 | `notification` | `notification-checker` | At-least-once event delivery per prefix/suffix filter; S3 data path never blocked by target outage |
| 14 | `audit` | `audit-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 15 | `tiering` | `tiering-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 16 | `tiered-restore` | `tiered-restore-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 17 | `s3-tables` | `s3-tables-checker` | Explicit only. The admin probe cannot certify feature behavior and returns `:unknown`. |
| 18 | [`quota`](quota-v1.md) | `quota-checker` | Hard quota v1 delete credit, bounded recovery and concurrent PUTs with an unlimited control and per-node verification |
| 19 | `on-demand-migration` | `on-demand-migration-checker` | Bit-exact lazy pull-through; local overwrite & delete tombstones strictly shadow legacy source (zero resurrection) |

## Scanner-Centric Issue-Driven Workloads (`--suite scanner`, 7 Workloads)

The scanner checkers evaluate observed scanner and data-plane evidence. Admin HTTP success alone does not demonstrate a scan, failover, recovery or repair.

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| S1 | `scanner-checkpoint-failover` | `scanner-checkpoint-failover-checker` | `#7108`, `#8494`, `#7964`, `#8461`, `#8457`, `#8618`, `#8141`, `#8297`, `#8888`: SATB convergence under writes, checkpoint survival across leader failover & lock timeouts, `scanner_cycle_mismatch` self-recovery, retryable follower recovery |
| S2 | `scanner-usage-convergence` | `scanner-usage-convergence-checker` | `#10810`, `#9520`, `#9471`, `#9664`, `#9672`, `#8478`, `#9543`, `#8670`, `#6958`, `#8106`, `#8924`: exits `usage_not_durable`/`Partial`, retains completed observations across sweeps/restarts across `datausageinfo`/`accountinfo`/`info`, quiet three-surface numeric & certificate convergence, observes follower dirty marks, zero `ENOENT` debt, read-only `/tmp` restore, ILM usage decrement, zero cluster-wide quota 503 |
| S3 | `scanner-mrf-discharge` | `scanner-mrf-discharge-checker` | `#9629`, `#9370`, `#8192`, `#5950`, `#7951`, `#7997`, `#8590`, `#8608`, `#9671`, `#9154`: discharges healthy/legacy/absent MRF entries, prevents MRF Normal bursts from starving scanner/read-repair heals, converges stranded `xl.meta.bkp` |
| S4 | `scanner-deep-bitrot` | `scanner-deep-bitrot-checker` | `#5821`, `#5837`, `#8005`, `#8007`, `#5863`, `#8015`, `#8377`, `#8764`: in-place bitrot heal without `EEXIST`, `xl.meta` corruption & 1-byte tail truncation repair, stale delete-marker rejoin reconciliation, bounded Deep cadence |
| S5 | `scanner-delete-recovery` | `scanner-delete-recovery-checker` | `#9517`, `#9560`, `#8464`, `#8666`, `#9673`, `#9594`, `#9461`, `#9647`, `#9015`: zero phantom keys or resurrected buckets, outdated-gen heal, ignores `.rustfs`, bounded legacy-residue quarantine, `DeleteObject` succeeds under `ENOSPC`, cleans sub-quorum MPUs |
| S6 | `scanner-ilm-repl-coupling` | `scanner-ilm-repl-coupling-checker` | `#8620`, `#8454`, `#8768`, `#9354`, `#9670`, `#8834`, `#8758`, `#9434`, `#8321`, `#7959`: deleted ILM stays stopped after restart, benign already-deleted expiry, replication backfill & zero HEAD-405 heal loops, atomic restore copy-back, tierless no-op & corrupt skip |
| S7 | `scanner-pool-fence` | `scanner-pool-fence-checker` | `#8456`, `#8961`, `#8477`, `#9469`, `#7967`, `#8667`, `#7968`, `#9196`, `#8564`: bounded cache working set, dynamic concurrency recovery, transient drive recovery, non-blocking status reads, >64 part probe, zero decommission `FileCorrupt` / cleanup orphans |
| S8 | `scanner-all-responsibilities` | `scanner-all-responsibilities-checker` | Concurrent all-6 `ScannerWorkSource` duties on `dual-3x2` (usage, ILM, bucket replication, site replication, autonomous bitrot heal, foreground traffic) |
| S9 | `scanner-foreground-sla` | `foreground-sla-checker` | 4-phase foreground latency/throughput isolation (`baseline` -> `scanner-active` -> `scanner-fault` -> `recovery`) |

In `scanner-usage-convergence`, `--scanner-append-only` exercises the continuous-write path of #10810. It checks matching completed estimates between acknowledged writes, retention across restart boundaries and quiet LIST reconciliation. It excludes ILM, deletes and quota probes. A run with no matching live estimate reports missing evidence.

For `scanner-usage-convergence` (and `--suite scanner` / `scanner-full`), strict mode defaults to requiring non-blank `bucket_incarnation` on both `DataUsageInfo` and `AccountInfo` (`:incarnation-fence-mode :strict-two-sided`), returning `:unknown` (`:quiet-verify-account-info-incarnation`) if `AccountInfo` omits `bucket_incarnation`. Pass `--allow-unincarnated-account-info` only when qualifying RustFS candidates whose `rustfs_madmin::BucketAccessInfo` wire schema omits `bucket_incarnation` while `DataUsageInfo` supplies it; this records `:incarnation-fence-mode :account-info-unincarnated-compat` in the verdict (proving numeric and certificate-timestamp convergence while still requiring `DataUsageInfo` `bucket_incarnation` and rejecting any populated incarnation mismatch, rather than proving two-sided incarnation fencing).

## Advanced & Upgrade Chaos Workloads (`--suite advanced` / `--suite upgrade` / `--suite cert`, 14 Workloads)

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| 1 | `rolling-upgrade-rollback` (`--suite upgrade`) | `rolling-upgrade-rollback-checker` | `#6747`, `#5922`, `#8003`, `#9815`: continuous GET/PUT/DELETE + `/minio/health/cluster` probes across mixed-version `old -> new -> old` rolling transitions; 0 GET 503 on surviving nodes, 100% SHA-256 preservation, health 200 while quorum holds |
| 2 | `rolling-upgrade-cas` (`--suite upgrade`, `--suite cert`) | `rolling-upgrade-cas-checker` | `backlog#3491`, `backlog#3489`: 1-by-1 mixed-version rolling upgrade (`--upgrade-from-binary` -> `--local-binary`) under continuous conditional CAS and versioned read/write traffic; 0 CAS linearizability regressions, 0 HTTP 500 `InternalError` spikes on mixed-version RPC, full cluster target-version convergence, and post-upgrade `/v3/scanner/status` + `/v3/datausageinfo` valid state guard (never deadlocked `Unknown`) |
| 3 | `conditional-cas` (`--suite cert`) | `conditional-cas-checker` | `backlog#3491` (Data-Lake / Apache Iceberg atomic commit linearizability): concurrent `If-None-Match: *` genesis race + monotonic `If-Match: "<etag>"` CAS transitions (`v0 -> v1 -> v2 ...`) under `partition`, `asymmetric-partition`, `pause`, `kill`; at most 1 genesis winner per table, zero forked dual CAS winners on the same parent ETag/seq, gap-free lineage with zero lost updates, byte-exact SHA-256 on every committed snapshot across all surviving endpoints, and anti-vacuous minimum CAS transition guard |
| 4 | `repl-delete-marker-chaos` (`--suite cert`) | `repl-delete-marker-checker` | `backlog#3478`, `backlog#3485`: multi-pool / dual-site replication with concurrent versioned PUTs, DeleteMarkers, and unversioned read-proxy GETs under chaos; zero stale-version resurrection past an acknowledged source DeleteMarker (`#3478`), zero sustained HTTP 503 read lock wedges during replication status write-back (`#3485`), zero orphan locks, and post-heal target DeleteMarker convergence |
| 5 | `cross-pool-lock-and-dual-commit` | `cross-pool-lock-and-dual-commit-checker` | `#9081`, multi-pool (`--pools 2`): concurrent cross-pool PUT, `If-Match` Multipart Complete, and WORM + Rebalance under partitions/kills; 0 orphan WRITE/READ locks in the V5 `topLocks` view and 0 duplicate `(key, version-id)` entries across pools |
| 6 | `ec1-rejoin-and-double-fault` | `ec1-rejoin-and-double-fault-checker` | `#9480`, `#8953`, `#9474`, `#9815`: `3x1` degraded non-existent `DELETE` never returns 500, `/minio/health/cluster` returns 200 during 1-node loss, stale `pool.bin` rejoin + second drive replacement recovery, bit-exact post-heal readback |
| 7 | `donor-shard-provenance` | `donor-shard-provenance-checker` | Equal-length (>=256 KiB) non-inline target/donor `part.1` swap at identical coding index; `GetObject` never returns HTTP 200 with donor bytes and deep heal (`scanMode=2`) never marks swapped shards `verified_healthy` without repairing them |
| 8 | `quota-v2-sharded-chaos` | `quota-v2-sharded-chaos-checker` | `#9807`: sharded v2 hard quota under high-concurrency PUT + `UploadPart` + trailing-slash keys + deletes; 0 false `QuotaExceeded` when live committed bytes < 50% of limit and 0 over-quota writes admitted |
| 9 | `slow-lock-rpc-h2-chaos` | `slow-lock-rpc-h2-chaos-checker` | `#7962`, `#9811`, `#8843`. Concurrent 4 KiB PUTs, exact seeded-object listings, and 16 MiB streaming GETs. With `:slow-lock-peer`, checks for 0 `ENHANCE_YOUR_CALM` GOAWAY and stalled internode bodies, bounded lock timeouts, and quorum progress. With `:crash-all`, requires a successful workload PUT and exact LIST after a witnessed full restart and before the next crash. With `:crash-all` alone, waits for each restarted node's `/health/ready` within the existing readiness budget, then requires its first signed LIST to succeed. |
| 10 | `s3-tables-rename-chaos` | `s3-tables-rename-chaos-checker` | `#9421`, `#8993`: concurrent cross-namespace `RenameTable` + snapshot commits under kills; clean restart recovery without permanent 503 `active_rename_id` wedge and matching cross-node catalog metadata |
| 11 | `versioned-site-repl-bulk-purge` | `versioned-site-repl-bulk-purge-checker` | `#9068`, `#9670`, `dual-3x2`: bulk `DeleteObjects` (up to 1,000 keys, with/without `VersionId`) + force-delete under WAN faults; 0 `ServiceUnavailable` batch failures, identical `ListObjectVersions` on Site A & Site B, and Site B disk space reclamation |
| 12 | `worm-adversarial-chaos` | `worm-adversarial-chaos-checker` | S3 Object Lock immutability under chaos against forged replication headers, multipart overwrites, self-`CopyObject`, batch null-version deletes, and `PutObjectRetention` downgrades; 0 unauthorized mutations/deletes and intact retention/bytes |
| 13 | `fresh-cluster-mrf-no-legacy-storm` | `fresh-cluster-mrf-no-legacy-storm-checker` | `#9810`, `#9790`: fresh cluster under write stalls and `.usage-cache.bin.bkp` corruption. Use non-inline writes with shard-integrity witnesses disabled to exercise held legacy replay. After recovery, pick a held key, acknowledge its delete, require HEAD 404 through every peer, and query each witnessed ID on its owner once active replay is idle. Check scanner progress independently. |
| 14 | `bulk-delete-windowed-s3c1307` | `bulk-delete-windowed-s3c1307-checker` | `#9707`, `#9893`, `#9892-B4`: windowed 32-key & 128-key `DeleteObjects` across `Enabled`, `Suspended`, WORM, and multi-pool buckets under concurrent overlapping PUTs, conditional duplicate pairs, degraded WORM isolation, restart reconciliation, and `/top/locks` leak checks |

For the #9811 restart case on provisioned hostname-based nodes, run `lein run test --topology 4x4 --workload slow-lock-rpc-h2-chaos --faults crash-all --time-limit 90 --nemesis-interval 20`. The continuous S3 workload exercises the cluster as it comes back. DNS lookups use the deployment resolver.

## Issue-Specific Regression Checkers

| Checker | Upstream Issue | Verified Invariants |
|---|---|---|
| `delete-legacy-ambiguous-mrf-checker` | `#9669` | When a finished delete transaction (`TxA` `CommitFinished`, 0/N `xl.meta`) coexists with a separate unjournaled legacy backup (`TxB` `LegacyAmbiguous`, `xl.meta.bkp` on 1/N drives): preserves the ambiguous backup and `TxA` receipts, parks MRF partial-write responsibility in `status="blocked_delete_legacy_ambiguous"` with full identity (bucket, object, incarnation, pool, set), rejects risk acceptance, keeps `failed_tasks <= 1` (no infinite re-admission), emits deduplicated keyed `heal_storage_repair_op` (`result="failed"`) and scheduler `state="blocked_delete_legacy_ambiguous"` (bucket/object/version_id), and clears the responsibility after operator residue resolution and `recheck`. |

## Live fixtures

| Workload | Required evidence |
|---|---|
| `site-replication` | Configure replication and a separate S3 peer in advance. Set `--site-peer-endpoint` and `--site-peer-bucket` with access for the test credentials. The harness compares acknowledged object digests on both sites. |
| `on-demand-migration` | Configure and enable migration for the test bucket. Supply `--migration-fixture-key` and `--migration-fixture-sha256` for an object present only on the source. The harness checks an increase in inline or background pull counters and an exact read of that fixture. |
| `lifecycle-transition` | Configure a transition rule and provide `--transition-storage-class`. Evidence includes a matching storage class and the acknowledged payload. |
| `decommission-safety`, `rebalance-safety` | The fixture must expose the active and completed states of the same movement. The test verifies acknowledged object payloads after completion. |
| `expansion-decommission-all-features`, `expansion-rebalance-all-features` | Provide two pools and a client thread for each node. A passing run requires active movement around successful S3 operations, matching terminal movement with positive progress and final checks from every endpoint. |

Other enterprise cases can require an external replicator, notification sink, audit sink, identity provider, licensed feature or tier fixture. An available Admin route alone yields an inconclusive result when the workload lacks the feature-specific observation.
