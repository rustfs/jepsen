# S3 API compatibility after recovery

Use disposable nodes. Jepsen setup clears RustFS data. Select one of the
three workloads below with `-w`. This example runs all three in sequence on four nodes.

```sh
for workload in conditional-get copy-object create-bucket-compat
do
  lein run test -w "$workload" --topology 4x1 --concurrency 4 \
    --faults kill --nemesis-interval 3 --time-limit 30 --rate 1 || exit 1
done
```

Use `--faults none` for a healthy control. Each workload creates a uniquely
named fixture before faults. The checker compares replies from every node
before faults and again after recovery. A missing fixture, node or readiness
barrier leaves the verdict inconclusive.

* `conditional-get` sends both quoted and bare ETags in If-Match and
  If-None-Match. A matching GET must preserve the bytes, ETag and user
  metadata. A cache hit must return 304 and a wrong If-Match must return
  412. This checks public API behavior only. Investigating the intermittent
  local inline metadata failure in [#9136](https://github.com/rustfs/rustfs/issues/9136)
  still requires the Rust test fixture.
* `copy-object` directly exercises the unquoted CopySourceIfMatch in
  [#1458](https://github.com/rustfs/rustfs/issues/1458) and a quoted control.
  It checks metadata replacement, source preservation and an exact 412
  for a mismatched source ETag. No object may appear at the denied key.
  UploadPartCopy must produce the same bytes after completion, including
  the first four bytes in a 206 range response.
* `create-bucket-compat` calls the SDK CreateBucket API for fresh names as
  in [#2079](https://github.com/rustfs/rustfs/issues/2079). It sends a
  plain request, a us-west-2 LocationConstraint body and an ownership-header
  variant. The fixture serves us-east-1 and us-west-2, and the SDK uses
  the matching region. Success is 200, or 201 with a location.
  A separate [RustFS 1.1.0 negative control](https://github.com/rustfs/rustfs/blob/1.1.0/crates/e2e_test/src/create_bucket_region_test.rs)
  explicitly submits us-east-1 and requires exactly 400 InvalidLocationConstraint.
  Each created bucket must be visible via HeadBucket on every node, and
  the rejected name must be absent. Any 409 or 501 fails the test.
