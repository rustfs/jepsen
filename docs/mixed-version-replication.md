# Mixed-version replication with a target outage

Use two independent sets of three disposable Linux nodes with two drives
per node. The Jepsen DB fixture installs binaries from the controller,
resets the data directories and kills a target process. Run both modes
on a fresh fixture with the same pinned candidate.

```sh
run_pair() {
  lein run test --workload mixed-version-replication --topology dual-3x2 \
    --nodes a1,a2,a3,b1,b2,b3 --pools 1 --concurrency 6 --faults kill \
    --local-binary /opt/fixtures/rustfs-main \
    --candidate-sha256 "$CANDIDATE_SHA256" --time-limit 120 "$@"
}
# Compatibility run from 1.0.3 at a1–a3 to main at b1–b3
run_pair --upgrade-from-binary /opt/fixtures/rustfs-1.0.3
# Independent control with main at both sites
run_pair --replication-same-binary
```

The two source options are mutually exclusive. The default compatibility
mode requires a separate 1.0.3 binary. The control requires matching candidate
digests at all six nodes. Inspect each run's `:comparison` separately. A
passing control cannot turn a compatibility failure into a pass.

The test verifies process identities and running binary digests at both ends
of the run. Each convergence phase uses its own `--time-limit` budget. A
complete inventory must agree across all six endpoints before deletion.

| Prefix | Marker replication | Version deletion | Required target evidence |
| --- | --- | --- | --- |
| `wal/` | Enabled | Enabled | The old version disappears after an explicit source DELETE. The new version stays readable and a separate key gains a marker. |
| `mirror/` | Enabled | Enabled | An unversioned source object is client-copied before the rule exists. Purging its `null` version must leave the independent target UUID readable. |
| `soft/` | Enabled | Disabled | The source marker arrives first. After the source removes the data version and the marker, the target retains both. A version-specific GET still returns the original payload. |
| `keep/` | Disabled | Enabled | The target keeps the current object after an unversioned source DELETE. |

The generator stops b3, performs the source deletes and writes a later object
under every prefix, then restarts b3. The evidence includes the stopped
process before and after deletion, the restarted process, all-node readiness,
every listed version and marker with its latest flag, and GET results. A
second complete observation five seconds after convergence catches delayed
changes. Failed operations, missing endpoints and absent outage evidence
cannot produce a pass.

## Reading the evidence

Each endpoint supplies its own version inventory and local GETs. The local
GETs use `x-minio-source-proxy-request: false`, which [prevents the RustFS
replication proxy from forwarding a miss](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/crates/ecstore/src/bucket/replication/replication_proxy.rs#L32-L50).
Source endpoints also issue ordinary client GETs and record them in
`:ordinary`. The checker reports `:proxy-readbacks` only for an expected local
miss whose ordinary response matches the version ID, SHA-256 and LIST entry
on all three target endpoints. This infers read-through from independent
observations. It does not trace the request. Missing ordinary reads prevent
a pass. A target marker or version mismatch remains a failure even when
the source can read that data through the proxy.

On 1.0.3 a local miss can fall back to the target even when a local delete
marker is current. Such observations include `:marker? true`. In the main
control, [a current local deletion blocks that fallback](https://github.com/rustfs/rustfs/blob/8fcc17e7831b20cb0edd921eb5f75492bbe1aa43/rustfs/src/app/object/shared.rs#L257-L280).
The checker reports a violation as `:source-marker-bypassed` separately
from a physical `:replication-mismatch`.

## Regression scope

The `wal/` and `mirror/` sequences follow [RustFS #9670](https://github.com/rustfs/rustfs/issues/9670).
They distinguish server-replicated IDs from the client-seeded versions in the
reporter’s follow-up. The multi-node test does not recreate the report's single-node NFS volumes or ingress.
The source is queried by its own `null` version. The target is queried by both
`null` and the UUID it assigned. An unrelated GET on 1.0.3 using a foreign UUID
can echo the unversioned object even though the source LIST only shows `null`.
The `soft/` sequence follows [RustFS #5442](https://github.com/rustfs/rustfs/issues/5442).
[The fix in #5449](https://github.com/rustfs/rustfs/pull/5449) assigns permanent
deletion of both data and marker versions to `DeleteReplication`. Only the
initial DELETE without a version ID uses `DeleteMarkerReplication`. This
test removes the two versions with separate version-specific DELETEs.
A bulk `DeleteObjects` request would exercise a separate API path. The
`keep/` sequence is an independent control.
