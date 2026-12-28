# Iceberg no-op overwrite during node loss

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

## Rebuilding the fixture

The checked-in `src/rustfs/jepsen/iceberg_fixture.edn` stores four compressed
objects. Running Jepsen needs no Python packages. For a rebuild, use an
isolated Python 3.12 environment from the repository root.

```sh
python -m pip install pyiceberg==0.10.0 pyarrow==20.0.0 fastavro==1.12.0
python scripts/generate-iceberg-noop.py
```

PyArrow reads the generated row back. PyIceberg writes a v2 manifest and
two manifest lists. An independent fastavro reader checks the paths, file
sizes, parent IDs and sequence numbers before and after substitution of the
warehouse UUID. Uncompressed Avro records allow equal-width substitution
without changing any encoded length.
