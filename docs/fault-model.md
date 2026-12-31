# Fault Model, Clock Skew & Result Interpretation

## Error Classification (`:fail` vs `:info`)

In Jepsen, accurately distinguishing definite failures from indeterminate outcomes is essential for Knossos and Elle:

- **`:fail` (Definite failure — operation did NOT commit)**:
  - HTTP `412 PreconditionFailed` / `409 ConditionalRequestConflict` (`If-Match` / `If-None-Match` rejected). AWS documents 409 on a conditional write as "this request did not apply; retry".
  - HTTP `400 BadRequest`, `403 Forbidden`, `405 MethodNotAllowed`
  - HTTP `501 NotImplemented` (RustFS returns this for unsupported conditional forms, such as `If-None-Match` with an ETag instead of `*`). The handler rejected the call before commit.
  - A conditional read-modify-write whose GET failed before the PUT was sent
  - Read errors (reads never mutate cluster state)
- **`:info` (Indeterminate outcome — write MAY have committed before failure)**:
  - Socket / connection timeouts (`SdkClientException`) after the mutating request was sent
  - HTTP `500 InternalError`, `503 SlowDown` / `ServiceUnavailable`, `408 RequestTimeout`
  - Connection reset during active `partition`, `kill`, or `packet` nemesis windows

A conditional PUT or append that never reaches the write is `:fail`, not `:info`. Treating that read failure as indeterminate lets Knossos or Elle pretend the write happened and hide a real stale read.

## Why `start-stop-daemon` Instead of `systemd`?

The official RustFS Linux `.deb`/`.rpm` systemd unit configures `Restart=always` and `ProtectClock=true`:
- `Restart=always` immediately revives killed nodes, defeating Jepsen's `:kill` nemesis.
- `ProtectClock=true` blocks clock adjustments on VM nodes, defeating Jepsen's `:clock` nemesis.

`rustfs.jepsen.db` therefore installs the verified static `rustfs` binary directly and manages it with `start-stop-daemon`.

## Storage & Network Chaos Faults

RustFS runs as the dedicated unprivileged `rustfs-jepsen` service user:

- **`drive`**: Removes permissions (`chmod 0000`) from one drive directory and verifies the daemon user cannot traverse it, restoring the original mode on heal/teardown.
- **`drive-ro`**: Switches one drive directory to read-only (`chmod 0555`), inducing write-asymmetry where that drive continues serving potentially stale reads while rejecting writes with `EACCES`.
- **`slow-disk`**: Simulates a degraded/sub-healthy HDD (gray failure) on a single drive via Linux `cgroup v2 io.max` (`MAJ:MIN` bandwidth/IOPS cap configurable via `--slow-disk-mbps` / `--slow-disk-iops`), with a bounded drive-local direct-IO/fsync saturation fallback when cgroup v2 `io` delegation is unavailable.
- **`bitrot`**: Corrupts physical `part.*` shards (1-byte bit-flip + 1-byte tail truncation) and `xl.meta` on one drive within parity tolerance, then submits a V5 `healJobs` request on the management listener with the bucket in the JSON body and `options.scanMode` set to `2`. Non-inline payloads exceed RustFS's `128 KiB/shard` (`16 KiB/shard` versioned) inline threshold so real `part.*` shards exist on disk.
- **`silent-bitrot`**: Injects bounded on-disk shard and `xl.meta` corruption on Site A below parity tolerance WITHOUT calling any manual heal endpoint, validating autonomous Data Scanner deep-scan repair.
- **`disk-full`**: Exhausts free space on a single dedicated drive mount via a bounded removable balloon file (`.jepsen-enospc-balloon`, capped by `--enospc-max-mb`), exercising `DiskError::DiskFull` and `ENOSPC` `DeleteObject` (`#9461`).
- **`crash-all`**: Simultaneously `SIGKILL`s all active cluster nodes in parallel and restarts them to validate `fsync` durability barriers and post-reboot recovery.
- **`asymmetric-partition`**: Injects one-way TCP drops and non-transitive bridge partitions (`A <-> B <-> C`, `A -X- C`) on the RustFS S3/RPC port using an isolated `JEPSEN_ASYM` iptables chain (never touching SSH).
- **`site-wan-partition` / `site-wan-clog`**: Isolates or degrades cross-site traffic between Site A and Site B on `dual-3x2` without disrupting intra-site quorum or SSH.
- **`packet`**: Applies `tc netem` delay, loss, reorder (paired with delay), duplicate, and corruption behaviors.
- **`clock-jump`** (independent VMs only): Jumps one or all cluster nodes' wall clocks forward by `--clock-jump-days` (default `+45 days`), exceeding 30-day WORM COMPLIANCE retention and 1-day ILM expiration thresholds, then restores them cleanly.
- **`rolling-upgrade`**: Performs 1-by-1 rolling node stop, binary swap between `--upgrade-from-binary` and `--local-binary` (plus reverse rollback cycle), restart, and readiness verification.
- **`donor-shard-swap`**: Locates a non-inline object's `part.1` on one drive and overwrites it with an equal-length intact `part.1` from a pre-seeded donor object at the same coding index, preserving an out-of-bucket backup for clean restore/teardown.
- **`slow-lock-peer`**: Applies selective `tc netem delay <ms>ms 500ms` (configurable via `--slow-lock-delay-ms`, default `3500`) solely on one peer's S3/RPC port (default `9000`) to exceed the 3s lock RPC deadline without touching SSH, cleaning its dedicated `88:` qdisc on heal.
- **`stale-disk-rejoin`**: Pauses (`SIGSTOP`) and port-isolates one node while surviving nodes advance `pool.bin` and object versions, then resumes it stale (with optional wipe/restart of a second node's drive for double-fault rejoin testing, `#9480`).

## Clock Skew Testing (VMs Only)

Docker containers share the host Linux kernel clock (`CAP_SYS_TIME` in one container shifts time for all containers and the host).
- **Docker default**: `--faults partition,kill,pause,packet,drive,drive-ro,asymmetric-partition`
- **Independent VMs (UTM, QEMU/KVM, cloud EC2/GCE instances)**: verify `sudo date -s '+30 seconds'` on `n1` does not shift `n2`, then pass `--faults partition,kill,pause,packet,drive,drive-ro,bitrot,disk-full,crash-all,asymmetric-partition,clock`.

## Interpreting `results.edn`

| `:valid?` | Meaning | Next Step |
|---|---|---|
| `true` | Every required checker passed for the recorded history | Archive the history with its workload, topology and fault settings |
| `false` | At least one checker rejected the recorded evidence | Find the failing component in `results.edn` and inspect its operations in the history before filing a consistency issue |
| `:unknown` | A required checker lacked evidence or could not finish | Inspect the component's reason, including unavailable fixtures, missing successful operations, failed fault injection or an analysis budget |

The register workload first runs a successful conditional create, an S3 conflict on the same object, and a successful ETag replacement. Its concurrent phase uses recent observations as CAS candidates. Knossos checks each object separately, with a five-second search budget per key. A timed-out key leaves the register result inconclusive unless another key proves a violation.

Client traffic and faults use separate time limits. A future fault therefore leaves busy clients eligible to continue in their configured window. Restarts during a fault window start the process and return control to the nemesis. The recovery phase removes the remaining faults and then verifies that the S3 API responds on every node before final verification.

## Restart with one unmounted drive

Run the explicit `unmounted-drive-restart` workload on a dedicated Linux `3x2` fixture. Its SSH user needs passwordless sudo and mount privileges. For container targets, give the three SSH nodes `CAP_SYS_ADMIN`. The workload requires unused `/var/lib/rustfs/data1` and `data2` mount points and creates its own temporary filesystems. Supply a candidate Linux binary.

```sh
lein run test --workload unmounted-drive-restart --topology 3x2 --pools 1 \
  --faults none --local-binary /path/to/rustfs --username jepsen --ready-timeout-sec 160
```

The 160-second readiness budget lets the affected node complete the 120-second RustFS peer-readmission window. The test starts with both drives mounted on each node, then restarts one node with `data1` unmounted and its writable backing directory visible. It checks acknowledged object bytes through that node and a peer, confirms that the fallback directory is still empty, and restores the original mount. After the second restart, every node must return both acknowledged payloads and the original drive format must match.
