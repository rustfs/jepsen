# S3 Vectors across a peer outage

Run this opt-in workload on a disposable single-site RustFS cluster with at
least four nodes and two clients. It stops the last peer and leaves a fresh
vector bucket in the test deployment. The workload enables S3 Vectors and
uses SigV4 with the `s3vectors` service.

```sh
lein run test --workload s3-vectors --nodes n1,n2,n3,n4 \
  --topology 4x1 --concurrency 4 --faults kill \
  --request-timeout-ms 15000 --rate 2 --time-limit 30
```

1. On the last peer, create a two-dimensional float32 index using Euclidean
   distance. Insert `anchor`, `shared` and `retired`. Read one ListVectors
   result and keep its continuation token in client memory.
2. Stop that peer. On separate surviving nodes, race a PutVectors batch
   updating `shared` and adding `added` against DeleteVectors for `retired`.
   The keys are disjoint, so either commit order must yield the same rows.
3. On a third node, finish the original scan. It must contain the original
   rows exactly once, with their original coordinates and metadata. A fresh
   paginated scan and GetVectors must both show the two new values and the
   unchanged anchor, with no retired key.
4. Restart the stopped peer and wait for readiness. Repeat the fresh reads
   through every endpoint, including the restarted peer.

Each fresh read also queries `[1, 1]` with the filter `lane = hit`. The
closest live row, `anchor`, is outside the filter. The old matching row,
`retired`, has been deleted. Only the new `shared` row qualifies, at
distance 1. This small fixture checks filter visibility and returned
metadata. Approximate nearest-neighbor recall is outside its scope.

The checker rejects failed requests, mixed snapshots, missing or duplicate
rows, and incorrect query results. Without overlapping mutation intervals,
confirmed outage and restart, readiness, and reads from every configured
peer, the history cannot pass. The fixed phase schedule controls the outage.
