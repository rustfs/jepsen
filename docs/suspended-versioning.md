# Suspended versioning after a null delete marker

Run only on disposable Jepsen nodes. The normal database setup clears RustFS data.

```sh
lein run test -w suspended-versioning --topology 4x1 --concurrency 4 \
  --faults kill --nemesis-interval 3 --time-limit 30 --rate 1
```

Use `--faults none` for the healthy control. Give every node at least one worker.
Missing node coverage or a missing readiness barrier makes the result inconclusive.

[The original report](https://github.com/rustfs/rustfs/issues/9713) requires
an older null delete marker below a newer **non-null** version. The warmup
writes v1 while enabled, suspends versioning and deletes, enables again to
write v2, then suspends again. It checks the version listing before the last
unqualified DELETE and immediately reads back the result.

The current GET must return NoSuchKey. Exactly one null delete marker must
be latest. Both named versions must retain the original bytes. The generator
checks each node before fault injection, samples reads during faults, then
checks each node again after recovery. A successful read exposing v2 or a
contradictory version listing fails the run even if later reads are correct.
