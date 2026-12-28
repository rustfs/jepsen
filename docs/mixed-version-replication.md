# Mixed-version replication with a target outage

This opt-in Jepsen test requires six disposable Linux nodes with two drives per
node. The source site runs RustFS 1.0.3 on a1–a3 and the target site runs a
pinned candidate on b1–b3. Both executable files must be available on the
Jepsen controller. The DB fixture installs them on writable node paths.

```sh
lein run test --workload mixed-version-replication --topology dual-3x2 \
  --nodes a1,a2,a3,b1,b2,b3 --pools 1 --concurrency 6 --faults kill \
  --upgrade-from-binary /opt/fixtures/rustfs-1.0.3 \
  --local-binary /opt/fixtures/rustfs-candidate \
  --candidate-sha256 "$CANDIDATE_SHA256" --time-limit 120
```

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

The `wal/` and `mirror/` sequences follow [RustFS #9670](https://github.com/rustfs/rustfs/issues/9670).
They distinguish server-replicated IDs from the client-seeded versions in the
reporter’s follow-up. The multi-node test does not recreate the report's single-node NFS volumes or ingress.
The source is queried by its own `null` version. The target is queried by both
`null` and the UUID it assigned. An unrelated GET on 1.0.3 using a foreign UUID
can echo the unversioned object even though the source LIST only shows `null`.
The `soft/` sequence follows [RustFS #5442](https://github.com/rustfs/rustfs/issues/5442).
The `keep/` sequence is an independent control.
