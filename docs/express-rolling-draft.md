# S3 Express rolling upgrade evidence

The storage rollout case targets the [S3 Express implementation](https://github.com/rustfs/rustfs/pull/10340)
and the [v7 to v8 metadata transition](https://github.com/rustfs/rustfs/blob/main/docs/architecture/s3-express-persistence.md).
Run on disposable test nodes with distinct old and new binaries. Pin the new
binary with `--candidate-sha256` and provide the old binary using
`--upgrade-from-binary`. The checker requires a successful pre-activation
rollback, an unchanged GP payload, a restored candidate and activation
evidence from every configured node.

The downgrade probe distinguishes installation failures, readiness failures,
a v7 startup rejection of the v8 checkpoint (`missing field 'gc_queue'`), and
live wire refusal by a pre-Express release (`:express-capability-refused`,
where general-purpose `:9000` starts on a distinct pre-Express binary digest
while `/rustfs/admin/v4/runtime/capabilities` omits `directory_write_v1` and
`CreateSession` is rejected over HTTP `>= 400`). A readiness timeout or
transport failure alone is inconclusive. The fixture checks restoration of the
candidate separately. Each node must subsequently prove both capabilities, a
running executable matching the pinned digest, and agreement on both GP and
directory object contents.

This remains a draft. The simulated histories exercise checker decisions.
They cannot establish that a particular pair of deployed releases will
produce this diagnostic or refuse startup. Run that two-binary experiment
before treating the rollout case as validated.
