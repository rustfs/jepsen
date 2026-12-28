# S3 Express rolling upgrade evidence

The storage rollout case targets the [S3 Express implementation](https://github.com/rustfs/rustfs/pull/10340)
and the [v7 to v8 metadata transition](https://github.com/rustfs/rustfs/blob/main/docs/architecture/s3-express-persistence.md).
Run on disposable test nodes with distinct old and new binaries. Pin the new
binary with `--candidate-sha256` and provide the old binary using
`--upgrade-from-binary`. The checker requires a successful pre-activation
rollback, an unchanged GP payload, a restored candidate and activation
evidence from every configured node.

The downgrade probe distinguishes installation failures, readiness failures
and a v7 rejection of the v8 checkpoint. It recognizes only a fresh log
entry for the missing `gc_queue` field after installing and launching the
old binary. A readiness timeout alone is inconclusive. The fixture checks
restoration of the candidate separately. Each node must subsequently prove
both capabilities, a running executable matching the pinned digest, and
agreement on both GP and directory object contents.

This remains a draft. The simulated histories exercise checker decisions.
They cannot establish that a particular pair of deployed releases will
produce this diagnostic or refuse startup. Run that two-binary experiment
before treating the rollout case as validated.
