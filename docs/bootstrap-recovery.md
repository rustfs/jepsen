# Interrupted bootstrap and blank member recovery

Run only in disposable 4x1 Jepsen environments with a private mount namespace
per node. Both tests own their fault window. Use one workload per invocation.

```
--workload interrupted-first-format --topology 4x1 --pools 1 --faults none --concurrency 4 --time-limit 120
--workload blank-member-rebuild --topology 4x1 --pools 1 --faults none --concurrency 4 --time-limit 120
```

The first run follows the deterministic disk state from
[rustfs/rustfs#9270](https://github.com/rustfs/rustfs/issues/9270). Three
members have a complete format. The fourth has the correct document under a
temporary UUID. The isolated empty volumes have no pool identity. Replay
requires a coherent four-drive set, a single deployment ID and successful
LIST and GET on every endpoint. This tests the state after an interrupted
rename. It does not force the original rename syscall to fail.

The second run covers a blank replacement with three intact peers
([#9509](https://github.com/rustfs/rustfs/issues/9509),
[#9511](https://github.com/rustfs/rustfs/issues/9511)). It requires the same
deployment identity and pre-existing marker across the replacement.
Temporary volumes are detached by the workload fixture. The usual Jepsen
disposable-data setup and teardown still apply.

A readiness timeout reports a failed recovery after staging. It does not
isolate the failed rename as the cause. A fully formatted set with no
bootstrap identity can also fail during pool metadata initialization.
Compare clean empty volumes and a complete four-file fixture, then inspect
the storage startup logs before attributing the failure to a specific step.
