# S3 Tables catalog recovery

This case covers [peer cache refresh](https://github.com/rustfs/rustfs/issues/9421)
and [cross-namespace rename recovery](https://github.com/rustfs/rustfs/issues/8993).
Run on an isolated object-backed RustFS cluster with at least four nodes.

```shell
--workload s3-tables-rename-chaos --topology 4x1 --concurrency 4 \
  --faults kill --time-limit 30 --rate 2
```

The fixture warms the disabled cache on each node and checks each peer on the
first request after enable, disable and re-enable. After creating the table,
disabling it must return a conflict without changing the table head.

Two independent clients read the same UUID, current schema and metadata
pointer. They use Iceberg REST `assert-table-uuid` and
`assert-current-schema-id` requirements to add different optional columns
and select the new schema. RustFS generates the metadata for this update.
The test expects overlapping request intervals, exactly one HTTP 200 and
one HTTP 409. A third peer must observe the winning column and metadata
location, a new version token and an advanced generation. This exercises
catalog metadata concurrency without writing any data snapshots.

The final node is then stopped while a surviving node renames the table
across namespaces. After restart and cluster readiness a further rename
must succeed. Independent LIST, LOAD, metadata pointer and ordinary-object
checks on all nodes must agree. This exercises outage recovery without a
guarantee of interrupting the precise server-side rename journal write.
