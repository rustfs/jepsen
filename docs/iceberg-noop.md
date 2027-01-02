# Iceberg commits during node loss

## Competing appends

`s3-tables-append` races two Iceberg REST commits against the same empty
table during a process outage. Use a disposable single-site cluster with
at least four nodes and two clients. The workload enables the object-backed
catalog and signs catalog requests with the `s3tables` service.

```sh
lein run test --workload s3-tables-append --nodes n1,n2,n3,n4 \
  --topology 4x1 --concurrency 4 --faults kill \
  --request-timeout-ms 15000 --rate 2 --time-limit 30
```

1. Stage two Parquet files with one row each in distinct date partitions,
   their manifests and manifest lists for both possible commit orders.
2. Kill the last node. Two clients on different endpoints read the same
   empty head, synchronize and submit snapshots 101 and 201. Both commits
   require the original table UUID and an absent `main` ref. The checker
   requires overlapping requests, one HTTP 200 and one HTTP 409 with
   `CommitFailedException`.
3. Read the winner through a third endpoint. Retry the rejected append
   with the winner as its required parent. The new manifest list retains
   the winner at sequence 1 and adds the second manifest at sequence 2.
4. Restart the node and wait for every endpoint. Each must return the
   same two-snapshot lineage, branch and metadata pointer as the retry.
   Fetch the two committed manifest lists, both manifests and both data
   files through each endpoint and verify their SHA-256 digests.

Either writer may win. A double commit, a lost row or a stale recovered
head fails the check. Missing outage, overlap or endpoint evidence leaves
an otherwise clean run inconclusive. The test verifies catalog metadata
and referenced objects directly, without a Spark query.

## No-op overwrite

`s3-tables-merge` tests the REST catalog commit produced when a merge
matches no partition. [RustFS #9631](https://github.com/rustfs/rustfs/issues/9631)
reported a rejection of that overwrite. The live-file and branch invariants
come from [#9768](https://github.com/rustfs/rustfs/pull/9768) and
[#9766](https://github.com/rustfs/rustfs/pull/9766). The test runs the
catalog protocol directly. It does not run Spark SQL.

Run this opt-in workload on a disposable single-site cluster with at least
four nodes. It uses object-backed catalog storage and one process outage.

```sh
lein run test --workload s3-tables-merge --nodes n1,n2,n3,n4 \
  --topology 4x1 --concurrency 4 --faults kill \
  --request-timeout-ms 15000 --rate 2 --time-limit 30
```

1. Create a fresh warehouse, namespace and Iceberg v2 table partitioned by
   `dt`. Append snapshot 101 with one real Parquet row for 2024-01-01.
2. Stop the last node and submit overwrite 102 through the second node.
   The REST request requires the original UUID and `main` at 101. Its
   manifest list retains the complete parent manifest and changes zero
   partitions.
3. Restart the stopped node and wait for all S3 endpoints. Read the table
   and its metadata pointer from every endpoint. Verify the two snapshots,
   branch, current ID, metadata generation and version token. Fetch both
   manifest lists, the shared manifest and the data file through every
   endpoint and compare their SHA-256 digests with the fixture.
4. Expire snapshot 101 through a third node. Repeat verification on every
   endpoint. Snapshot 102 and `main` must survive with the same live data
   and manifest. The expired snapshot's manifest list may be reclaimed.

The checker rejects failed commits, stale heads, lost branches, changed
file contents and a retained parent after expiration. An incomplete set of
endpoint observations or a missing outage cannot certify the run.

## Rebuilding the fixtures

The checked-in `src/rustfs/jepsen/iceberg_fixture.edn` stores four compressed
objects. The append workload reuses three of them and adds five from
`iceberg_append_fixture.edn`. Running Jepsen needs no Python packages.
For a rebuild, use an isolated Python 3.12 environment from the repository
root.

```sh
python -m pip install pyiceberg==0.10.0 pyarrow==20.0.0 fastavro==1.12.0
python scripts/generate-iceberg-noop.py
```

PyArrow reads both generated rows back. PyIceberg writes two v2 manifests
and five manifest lists. An independent fastavro reader checks paths, file
sizes, parent IDs and sequence numbers before and after substitution of the
warehouse UUID. Uncompressed Avro records allow equal-width substitution
without changing any encoded length.
