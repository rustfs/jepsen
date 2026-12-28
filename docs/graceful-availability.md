# Availability during a graceful departure

On a fresh disposable three- or four-node pool that can lose a member and
retain write quorum, add these options to the Jepsen test command.

```
--topology 4x1 --workload availability --faults none --concurrency 4 --time-limit 90
```

The client owns the fault. It requires an 837-byte HEAD and matching GET from
each endpoint ([#9518](https://github.com/rustfs/rustfs/issues/9518)), six
successful CreateMultipartUpload and AbortMultipartUpload pairs
([#8822](https://github.com/rustfs/rustfs/issues/8822)), then sends SIGTERM
to the second member and submits eight distinct PUTs through its peer
([#9586](https://github.com/rustfs/rustfs/issues/9586)). It waits for the
old process to exit, starts a new process, and checks every object on
every endpoint. A request failure, a payload mismatch, or any MPU or PUT
taking at least four seconds fails this short probe. Missing evidence is
inconclusive. The bound is a regression trigger for individual calls in a
small sample. It does not estimate production p99 or exercise a LIST storm.
