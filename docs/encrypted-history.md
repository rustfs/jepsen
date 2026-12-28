# Encrypted version histories

`encrypted-version-history` writes two different non-inline objects to the same key with SSE-KMS and an explicit key ID. Both PUTs must acknowledge distinct version IDs. While the nemesis runs, clients issue full and range reads. After recovery, every node reads each immutable version both ways and reads the current version without a version ID.

The checker joins the returned version ID, encryption mode, KMS key ID, SHA-256 and length to the acknowledged write. Range reads must return 206, the requested byte interval and the expected plaintext slice. A missing acknowledged version or a failed final read fails the check even if another attempt succeeds. An indeterminate PUT, missing node or missing successful load sample leaves the run inconclusive when no incorrect response was observed.

`encrypted-tier-history` adds two synchronous transition requests scoped to the generated object key. Between the first transition and the overwrite, the workload samples up to 30 version-specific GETs at one-second intervals. Each attempt is recorded separately. At least one must report the configured cold storage class. The retry runs after the overwrite. Final reads of the older version must still report the cold class and recover its original bytes. A transition request returning HTTP 200 without an observed cold version provides insufficient evidence.

Use a KMS key shared by all RustFS nodes. Configure the KMS backend for the fresh servers deployed by Jepsen through `--rustfs-env` or the node service environment. With a persistent external KMS, provision the key there before the test. A local KMS requires the same key material on each node in a key directory outside the Jepsen data volumes.

The tier workload creates its own unique versioned source bucket after the database starts, registers an online-readable RustFS remote tier, and installs a zero-day rule limited to the run’s object prefix. Supply a dedicated existing bucket at an external RustFS endpoint reachable by every test node and an unused tier name. Both deployments must accept the test credentials. The target retains its scratch data after the test.

```sh
lein run test --topology 3x2 --workload encrypted-version-history \
  --bucket jepsen-kms --kms-key-id "$TEST_KMS_KEY_ID"
lein run test --topology 3x2 --workload encrypted-tier-history \
  --kms-key-id "$TEST_KMS_KEY_ID" --transition-storage-class JEPSENCOLD \
  --cold-tier-endpoint "$TEST_COLD_ENDPOINT" --cold-tier-bucket jepsen-cold-target
```

These histories record S3 responses and the named tier reported by RustFS. Verifying ciphertext physically written on remote media requires storage-side evidence.

## SSE-S3 with no service default KMS key

`sse-s3-without-kms-default` runs the versioned history with explicit `AES256`. Before writes, each node must reject an SSE-KMS PUT with the error indicating that the running KMS service has no default key. Two acknowledged SSE-S3 versions and all final full and range reads must report `AES256`, omit the KMS key ID and return their expected bytes.

Enable a KMS backend on every test node without setting `RUSTFS_KMS_DEFAULT_KEY_ID`. Provision the same `RUSTFS_SSE_S3_MASTER_KEY` on every node. For the local backend, also configure its key directory and local KMS master key. Then run the workload against the test cluster.

```sh
lein run test --topology 3x2 --workload sse-s3-without-kms-default \
  --bucket jepsen-sse-s3
```
